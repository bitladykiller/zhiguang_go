package knowpost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"github.com/zhiguang/app/internal/storage"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/errcode"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type lostVideoAck struct{ videoStore }

func (s lostVideoAck) CompleteVideo(ctx context.Context, key, id string, parts []storage.VideoPart) error {
	if err := s.videoStore.CompleteVideo(ctx, key, id, parts); err != nil {
		return err
	}
	return context.DeadlineExceeded
}

func TestVideoMultipartMySQLMinIO(t *testing.T) {
	dsn, endpoint := os.Getenv("ZG_VIDEO_TEST_DSN"), os.Getenv("ZG_VIDEO_TEST_S3")
	if dsn == "" || endpoint == "" {
		t.Skip("requires isolated MySQL and MinIO")
	}
	ctx := t.Context()
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	videoAssertNoError(t, err)
	pool, err := db.DB()
	videoAssertNoError(t, err)
	t.Cleanup(func() { pool.Close() })
	creds := credentials.NewStaticV4(os.Getenv("ZG_VIDEO_TEST_S3_USER"), os.Getenv("ZG_VIDEO_TEST_S3_PASSWORD"), "")
	client, err := minio.New(strings.TrimPrefix(endpoint, "http://"), &minio.Options{Creds: creds, Region: "us-east-1"})
	videoAssertNoError(t, err)
	const bucket = "video-integration"
	videoAssertNoError(t, client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}))
	store, err := storage.NewS3Storage(config.S3Config{Endpoint: endpoint, AccessKeyID: os.Getenv("ZG_VIDEO_TEST_S3_USER"), AccessKeySecret: os.Getenv("ZG_VIDEO_TEST_S3_PASSWORD"), Bucket: bucket, PathStyle: true})
	videoAssertNoError(t, err)
	a, b := NewVideoService(db, store, zap.NewNop()), NewVideoService(db, store, zap.NewNop())
	videoAssertNoError(t, db.Exec("INSERT INTO users (id,nickname) VALUES (70001,'video author'),(70002,'other author')").Error)
	videoAssertNoError(t, db.Exec("INSERT INTO know_posts (id,creator_id) VALUES (70101,70001),(70102,70001),(70103,70001),(70104,70001)").Error)
	const owner uint64 = 70001
	cache := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: cache.Addr()})
	t.Cleanup(func() { rdb.Close() })
	write := NewKnowPostService(db, NewRealSnowflakeForTest(t), rdb, nil, nil, zap.NewNop(), nil, nil)
	write.EnableVideos()
	file := filepath.Join(t.TempDir(), "sample.mp4")
	out, err := exec.CommandContext(ctx, "ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=blue:s=160x120:d=1", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-movflags", "+faststart", file).CombinedOutput()
	videoAssertNoError(t, err, string(out))
	valid, err := os.ReadFile(file)
	videoAssertNoError(t, err)
	// A trailing ISO BMFF free box makes a valid two-part fixture.
	video := append(append(bytes.Clone(valid), 0, 128, 0, 8, 'f', 'r', 'e', 'e'), make([]byte, videoPartSize)...)
	plan := func(data []byte) videoPlan {
		p := videoPlan{Size: int64(len(data))}
		for start := 0; start < len(data); start += videoPartSize {
			sum := sha256.Sum256(data[start:min(start+videoPartSize, len(data))])
			p.Checksums = append(p.Checksums, base64.StdEncoding.EncodeToString(sum[:]))
		}
		return p
	}
	step := func(t *testing.T, s *VideoService) {
		t.Helper()
		worked, err := s.work(ctx)
		videoAssertTrue(t, worked)
		videoAssertNoError(t, err)
	}
	current := func(t *testing.T, post uint64, id string) videoUpload {
		t.Helper()
		u, err := b.find(ctx, post, owner, id)
		videoAssertNoError(t, err)
		return u
	}
	sign := func(t *testing.T, s *VideoService, u videoUpload, n int) videoPartURL {
		t.Helper()
		urls, err := s.sign(ctx, u, u.ManifestID, []int{n})
		videoAssertNoError(t, err)
		return urls[0]
	}
	put := func(part videoPartURL, data []byte) (int, error) {
		req, err := http.NewRequestWithContext(ctx, "PUT", part.URL, bytes.NewReader(data))
		if err != nil {
			return 0, err
		}
		req.Header.Set("x-amz-checksum-sha256", part.SHA256)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, err
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		if res.StatusCode >= 400 {
			return res.StatusCode, fmt.Errorf("%s", body)
		}
		return res.StatusCode, nil
	}
	t.Run("cross-instance resume and lost completion acknowledgement", func(t *testing.T) {
		const post uint64 = 70101
		var wg sync.WaitGroup
		results := make([]videoUpload, 2)
		errs := make([]error, 2)
		for i, s := range []*VideoService{a, b} {
			wg.Go(func() { results[i], errs[i] = s.create(ctx, post, owner, plan(video)) })
		}
		wg.Wait()
		videoAssertNoError(t, errs[0])
		videoAssertNoError(t, errs[1])
		videoAssertEqual(t, results[0].ID, results[1].ID)
		_, err := b.create(ctx, post, owner, plan(valid))
		videoAssertErrorIs(t, err, errcode.ErrConflict)
		_, err = b.find(ctx, post, owner+1, results[0].ID)
		videoAssertErrorIs(t, err, errcode.ErrNotFound)
		step(t, a)
		u := current(t, post, results[0].ID)
		p2 := sign(t, a, u, 2)
		videoAssertEqual(t, "uploading", u.State)
		videoAssertErrorIs(t, write.Publish(ctx, owner, post), errcode.ErrConflict)
		code, err := put(p2, bytes.Repeat([]byte{55}, len(video)-videoPartSize))
		videoAssertError(t, err)
		videoAssertEqual(t, 400, code)
		// Closing the writer early simulates a browser disconnect before the part is complete.
		pr, pw := io.Pipe()
		req, err := http.NewRequestWithContext(ctx, "PUT", p2.URL, pr)
		videoAssertNoError(t, err)
		req.ContentLength = int64(len(video) - videoPartSize)
		req.Header.Set("x-amz-checksum-sha256", p2.SHA256)
		wg.Go(func() {
			defer pw.CloseWithError(io.ErrUnexpectedEOF)
			_, _ = pw.Write(video[videoPartSize : videoPartSize+4])
		})
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		videoAssertError(t, err)
		wg.Wait()
		code, err = put(sign(t, b, u, 1), video[:videoPartSize])
		videoAssertNoError(t, err)
		videoAssertEqual(t, 200, code)
		state, err := b.status(ctx, u)
		videoAssertNoError(t, err)
		videoAssertEqual(t, []int{1}, state.Confirmed)
		videoAssertEqual(t, []int{2}, state.Missing)
		_, err = a.requestComplete(ctx, u)
		videoAssertNoError(t, err)
		step(t, b)
		videoAssertEqual(t, "uploading", current(t, post, u.ID).State)
		duplicate := sign(t, b, u, 2)
		for i, part := range []videoPartURL{p2, duplicate} {
			wg.Go(func() { _, errs[i] = put(part, video[videoPartSize:]) })
		}
		wg.Wait()
		videoAssertNoError(t, errs[0])
		videoAssertNoError(t, errs[1])
		approved := make([]error, 20)
		for i := range approved {
			wg.Go(func() { _, approved[i] = b.requestComplete(ctx, u) })
		}
		wg.Wait()
		for _, err := range approved {
			videoAssertNoError(t, err)
		}
		a.store = lostVideoAck{store}
		worked, err := a.work(ctx)
		a.store = store
		videoAssertTrue(t, worked)
		videoAssertErrorIs(t, err, context.DeadlineExceeded)
		videoAssertNoError(t, db.Model(&videoUpload{}).Where("id = ?", u.ID).Update("next_attempt_at", videoDue(-time.Second)).Error)
		step(t, b)
		step(t, b)
		videoAssertEqual(t, "ready", current(t, post, u.ID).State)
		var count int64
		videoAssertNoError(t, db.Model(&postVideo{}).Where("post_id = ?", post).Count(&count).Error)
		videoAssertEqual(t, int64(1), count)
		_, err = b.playback(ctx, post, owner+1)
		videoAssertErrorIs(t, err, errcode.ErrNotFound)
		url, err := b.playback(ctx, post, owner)
		videoAssertNoError(t, err)
		rangeReq, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		videoAssertNoError(t, err)
		rangeReq.Header.Set("Range", "bytes=0-15")
		res, err := http.DefaultClient.Do(rangeReq)
		videoAssertNoError(t, err)
		defer res.Body.Close()
		videoAssertEqual(t, 206, res.StatusCode)
		payload, err := io.ReadAll(res.Body)
		videoAssertNoError(t, err)
		videoAssertEqual(t, video[:16], payload)
		res, err = http.Get(url)
		videoAssertNoError(t, err)
		payload, err = io.ReadAll(res.Body)
		res.Body.Close()
		videoAssertNoError(t, err)
		videoAssertEqual(t, sha256.Sum256(video), sha256.Sum256(payload))
		videoAssertNoError(t, write.Publish(ctx, owner, post))
		_, err = b.playback(ctx, post, 0)
		videoAssertNoError(t, err)
		videoAssertNoError(t, write.UpdateVisibility(ctx, owner, post, KnowPostVisibilityPrivate))
		_, err = b.playback(ctx, post, 0)
		videoAssertErrorIs(t, err, errcode.ErrNotFound)
		videoAssertNoError(t, write.Delete(ctx, owner, post))
		deleted := current(t, post, u.ID)
		videoAssertEqual(t, "cancelled", deleted.State)
		videoAssertTrue(t, deleted.NextAttemptAt.After(time.Now().Add(12*24*time.Hour)))
		_, err = b.playback(ctx, post, owner)
		videoAssertErrorIs(t, err, errcode.ErrNotFound)
		_, err = store.StatVideo(ctx, u.ObjectKey)
		videoAssertNoError(t, err)
	})
	t.Run("cancel and expired upload cleanup", func(t *testing.T) {
		for i, post := range []uint64{70102, 70103} {
			u, err := a.create(ctx, post, owner, plan(valid))
			videoAssertNoError(t, err)
			step(t, b)
			u = current(t, post, u.ID)
			_, err = put(sign(t, a, u, 1), valid)
			videoAssertNoError(t, err)
			if i == 0 {
				videoAssertNoError(t, b.cancel(ctx, u))
			} else {
				expired := videoDue(-time.Minute)
				videoAssertNoError(t, db.Model(&videoUpload{}).Where("id = ?", u.ID).Updates(map[string]any{"expires_at": expired, "next_attempt_at": expired}).Error)
				step(t, a)
				videoAssertEqual(t, "expired", current(t, post, u.ID).State)
			}
			videoAssertNoError(t, db.Model(&videoUpload{}).Where("id = ?", u.ID).Update("next_attempt_at", videoDue(-time.Second)).Error)
			step(t, b)
			_, err = store.VideoParts(ctx, u.ObjectKey, u.StorageUploadID)
			videoAssertEqual(t, "NoSuchUpload", minio.ToErrorResponse(err).Code)
			_, err = a.sign(ctx, current(t, post, u.ID), u.ManifestID, []int{1})
			videoAssertErrorIs(t, err, errcode.ErrConflict)
		}
	})
	t.Run("invalid media and late worker fencing", func(t *testing.T) {
		const post uint64 = 70104
		payload := []byte("this is not a video")
		u, err := a.create(ctx, post, owner, plan(payload))
		videoAssertNoError(t, err)
		step(t, a)
		u = current(t, post, u.ID)
		_, err = put(sign(t, b, u, 1), payload)
		videoAssertNoError(t, err)
		_, err = a.requestComplete(ctx, u)
		videoAssertNoError(t, err)
		step(t, a)
		step(t, b)
		videoAssertEqual(t, "failed", current(t, post, u.ID).State)
		changed, err := a.updateJob(db, u, map[string]any{"state": "ready"})
		videoAssertNoError(t, err)
		videoAssertFalse(t, changed)
		_, err = b.playback(ctx, post, owner)
		videoAssertErrorIs(t, err, errcode.ErrNotFound)
	})
	t.Run("unauthenticated API", func(t *testing.T) {
		router := gin.New()
		handler := NewKnowPostHandler(nil, nil, nil)
		handler.SetVideos(a)
		handler.RegisterRoutes(router.Group("/api/v1"))
		res := httptest.NewRecorder()
		router.ServeHTTP(res, httptest.NewRequest("GET", "/api/v1/knowposts/70101/video-uploads", nil))
		videoAssertEqual(t, 401, res.Code)
	})
	t.Run("chrome reload resume and playback", func(t *testing.T) {
		cli := os.Getenv("ZG_VIDEO_TEST_BROWSER_CLI")
		if cli == "" {
			t.Skip("set ZG_VIDEO_TEST_BROWSER_CLI to a Playwright CLI executable")
		}
		chrome, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		dist := filepath.Join("..", "..", "frontend", "dist")
		_, err := os.Stat(filepath.Join(dist, "index.html"))
		videoAssertNoError(t, err)
		reader := NewKnowPostDetailService(NewKnowPostRepository(db), rdb, nil, nil, nil, zap.NewNop(), nil)
		var routers []http.Handler
		var workers sync.WaitGroup
		for _, service := range []*VideoService{a, b} {
			router := gin.New()
			router.Use(func(c *gin.Context) {
				if c.GetHeader("Authorization") == "Bearer video-browser-test" {
					c.Set("user_id", owner)
				}
			})
			handler := NewKnowPostHandler(write, reader, nil)
			handler.SetVideos(service)
			handler.RegisterRoutes(router.Group("/api/v1"))
			routers = append(routers, router)
			workers.Go(func() { service.Start(chrome) })
		}
		defer func() { cancel(); workers.Wait() }()
		var requests atomic.Uint32
		static := http.FileServer(http.Dir(dist))
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasPrefix(r.URL.Path, "/api/"):
				routers[requests.Add(1)%2].ServeHTTP(w, r)
			case strings.HasPrefix(r.URL.Path, "/assets/"), strings.HasPrefix(r.URL.Path, "/covers/"):
				static.ServeHTTP(w, r)
			default:
				http.ServeFile(w, r, filepath.Join(dist, "index.html"))
			}
		}))
		defer server.Close()
		fixture := filepath.Join(t.TempDir(), "multipart.mp4")
		videoAssertNoError(t, os.WriteFile(fixture, video, 0600))
		browserSession := "-s=zg-video-" + filepath.Base(t.TempDir())
		defer exec.Command(cli, browserSession, "close").Run()
		out, err := exec.CommandContext(chrome, cli, browserSession, "open", "about:blank", "--browser=chrome").CombinedOutput()
		videoAssertNoError(t, err, string(out))
		arguments, err := json.Marshal([]string{server.URL, fixture})
		videoAssertNoError(t, err)
		code := "async page => { const [origin, fixture] = " + string(arguments) + ";\n" + videoBrowserTest + "\n}"
		out, err = exec.CommandContext(chrome, cli, browserSession, "run-code", code).CombinedOutput()
		videoAssertNoError(t, err, string(out))
		videoAssertTrue(t, bytes.Contains(out, []byte("upload resume and playback passed")), string(out))
	})
}

const videoBrowserTest = `
  await page.addInitScript(() => {
    if (!localStorage.getItem("zhiguang.auth")) {
      const expiry = "2099-01-01T00:00:00Z";
      localStorage.setItem("zhiguang.auth", JSON.stringify({accessToken: "video-browser-test", accessTokenExpiresAt: expiry, refreshToken: "test", refreshTokenExpiresAt: expiry}));
      localStorage.setItem("zhiguang.user", JSON.stringify({id: "70001", name: "视频测试", skills: []}));
    }
  });
  await page.goto(origin + "/create");
  const input = page.getByLabel("知文视频", { exact: true });
  await input.waitFor();
  const secondPart = url => url.searchParams.get("partNumber") === "2";
  await page.route(secondPart, route => route.fulfill({status: 503, headers: {"Access-Control-Allow-Origin": "*"}, body: "<Error><Code>SlowDown</Code></Error>"}));
  const firstDone = page.waitForResponse(response => new URL(response.url()).searchParams.get("partNumber") === "1" && response.status() === 200);
  await input.setInputFiles(fixture);
  await firstDone;
  await page.reload();
  await page.getByText("等待续传", { exact: true }).waitFor();
  const confirmed = await page.getByRole("progressbar").getAttribute("value");
  if (Number(confirmed) !== 8388608) throw Error("confirmed first part missing after reload");
  await page.unroute(secondPart);
  const parts = [];
  page.on("request", request => {
    const number = new URL(request.url()).searchParams.get("partNumber");
    if (number && request.method() === "PUT") parts.push(number);
  });
  await input.setInputFiles(fixture);
  await page.getByText("视频已就绪", { exact: true }).waitFor({ timeout: 30000 });
  if (parts.join(",") !== "2") throw Error("expected only part 2 to be uploaded after reload");
  await page.locator("#title").fill("视频续传测试");
  await page.locator("#content").fill("浏览器恢复上传后发布");
  await page.getByRole("button", { name: "发布知文" }).click();
  await page.waitForURL("**/post/**");
  const video = page.locator("video[aria-label='知文视频']");
  await video.waitFor();
  await page.waitForFunction(() => document.querySelector("video")?.readyState >= 1);
  const duration = await video.evaluate(el => el.duration);
  if (duration < 0.9 || duration > 1.1) throw Error("unexpected media duration");
  return "upload resume and playback passed";
`

func TestVideoManifest(t *testing.T) {
	sum := base64.StdEncoding.EncodeToString(make([]byte, 32))
	good := videoPlan{Size: videoPartSize + 1, Checksums: []string{sum, sum}}
	id, err := good.id()
	videoAssertNoError(t, err)
	videoAssertEqual(t, 64, len(id))
	for _, invalid := range []videoPlan{{}, {Size: 1, Checksums: []string{"bad"}}, {Size: videoPartSize + 1, Checksums: []string{sum}}, {Size: videoMaxSize + 1}} {
		_, err := invalid.id()
		videoAssertErrorIs(t, err, errcode.ErrBadRequest)
	}
}

func videoAssertNoError(t *testing.T, err error, details ...string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%v %v", err, details)
	}
}

func videoAssertEqual[T any](t *testing.T, want, got T) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func videoAssertTrue(t *testing.T, ok bool, details ...any) {
	t.Helper()
	if !ok {
		t.Fatalf("expected true: %v", details)
	}
}

func videoAssertFalse(t *testing.T, ok bool) {
	t.Helper()
	videoAssertTrue(t, !ok)
}

func videoAssertErrorIs(t *testing.T, err, target error) {
	t.Helper()
	var got, want *errcode.AppError
	if errors.As(err, &got) && errors.As(target, &want) && got.Code == want.Code {
		return
	}
	if !errors.Is(err, target) {
		t.Fatalf("got %v, want %v", err, target)
	}
}

func videoAssertError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error")
	}
}
