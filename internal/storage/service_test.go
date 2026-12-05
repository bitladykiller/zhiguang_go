package storage

import (
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zhiguang/app/pkg/config"
)

func testS3Config(endpoint string) config.S3Config {
	return config.S3Config{Endpoint: endpoint, AccessKeyID: "zg-local-test", AccessKeySecret: "zg-local-test-password", Bucket: "zhiguang-media", PathStyle: true}
}

func TestS3PresignUsesBrowserOriginAndSignedHeaders(t *testing.T) {
	svc, err := NewS3Storage(testS3Config("http://localhost:9000"))
	if err != nil {
		t.Fatal(err)
	}
	key := svc.GenerateObjectKey(42, "files", "封面 1.png")
	if !ownsObject(42, key) || ownsObject(43, key) || ownsObject(42, "users/42/../43/a.png") || key == svc.GenerateObjectKey(42, "files", "封面 1.png") {
		t.Fatalf("unexpected ownership or uniqueness for %q", key)
	}
	signed, err := svc.PresignUpload(t.Context(), key, "image/png")
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(signed)
	if err != nil {
		t.Fatal(err)
	}
	if u.Host != "localhost:9000" || u.Path != "/zhiguang-media/"+key || u.Query().Get("X-Amz-SignedHeaders") != "content-type;host" {
		t.Fatalf("unexpected signed URL %s", signed)
	}
}

func TestMinIOSignedUploadAndDownload(t *testing.T) {
	endpoint := os.Getenv("ZG_MINIO_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires an isolated MinIO with zhiguang-media bucket")
	}
	svc, err := NewS3Storage(testS3Config(endpoint))
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	key := svc.GenerateObjectKey(42, "files", "sample.pdf")
	upload, err := svc.PresignUpload(t.Context(), key, "application/pdf")
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range []struct {
		mediaType string
		want      int
	}{{"text/plain", 403}, {"application/pdf", 200}} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, upload, strings.NewReader("example file"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", attempt.mediaType)
		req.Header.Set("Origin", "http://localhost")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != attempt.want {
			t.Fatalf("put %d: %s (%v)", resp.StatusCode, body, readErr)
		}
	}
	download, err := svc.PresignDownload(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	public, _ := url.Parse(download)
	public.RawQuery = ""
	for _, attempt := range []struct {
		url  string
		want int
	}{{public.String(), 403}, {download, 200}} {
		resp, err := client.Get(attempt.url)
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != attempt.want || (attempt.want == 200 && string(body) != "example file") {
			t.Fatalf("download %d: %s (%v)", resp.StatusCode, body, readErr)
		}
	}
}
