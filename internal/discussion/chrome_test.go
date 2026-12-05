package discussion

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zhiguang/app/pkg/config"
	"github.com/zhiguang/app/pkg/idgen"
	"github.com/zhiguang/app/pkg/response"
	"go.uber.org/zap"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestDiscussionChrome(t *testing.T) {
	cli := os.Getenv("ZG_DISCUSSION_BROWSER")
	dsn := os.Getenv("ZG_DISCUSSION_TEST_DSN")
	if cli == "" || dsn == "" {
		t.Skip("requires Chrome and isolated MySQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	must(t, err)
	pool, err := db.DB()
	must(t, err)
	defer pool.Close()
	must(t, db.Exec("INSERT INTO users(id,nickname) VALUES (200,'作者'),(201,'读者')").Error)
	must(t, db.Exec("INSERT INTO know_posts(id,creator_id,status,visible,title) VALUES (21,200,'published','public','讨论测试')").Error)
	ids, err := idgen.NewSnowflakeGenerator(&config.IDGeneratorConfig{WorkerID: 3})
	must(t, err)
	worker := NewWorker(db, zap.NewNop())
	var workers sync.WaitGroup
	workers.Go(func() { worker.Start(ctx) })
	defer func() { cancel(); workers.Wait() }()
	router := gin.New()
	router.Use(func(c *gin.Context) {
		switch c.GetHeader("Authorization") {
		case "Bearer test-reader":
			c.Set("user_id", uint64(201))
		case "Bearer test-author":
			c.Set("user_id", uint64(200))
		}
	})
	api := router.Group("/api/v1")
	NewHandler(NewService(db, ids)).RegisterRoutes(api)
	api.GET("/knowposts/:id", func(c *gin.Context) {
		response.Success(c, gin.H{"id": "21", "title": "讨论测试", "body": "浏览器验收正文", "author_id": "200", "author_nickname": "作者"})
	})
	dist := filepath.Join("..", "..", "frontend", "dist")
	assets := http.FileServer(http.Dir(dist))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/"):
			router.ServeHTTP(w, r)
		case strings.HasPrefix(r.URL.Path, "/assets/"), strings.HasPrefix(r.URL.Path, "/covers/"):
			assets.ServeHTTP(w, r)
		default:
			http.ServeFile(w, r, filepath.Join(dist, "index.html"))
		}
	}))
	defer server.Close()
	name := "-s=zg-discussion-" + filepath.Base(t.TempDir())
	defer exec.Command(cli, name, "close").Run()
	out, err := exec.CommandContext(ctx, cli, name, "open", "about:blank", "--browser=chrome").CombinedOutput()
	if err != nil {
		t.Fatalf("open Chrome: %v\n%s", err, out)
	}
	origin, _ := json.Marshal(server.URL)
	code := "async page => { const origin = " + string(origin) + ";\n" + browserScenario + "\n}"
	out, err = exec.CommandContext(ctx, cli, name, "run-code", code).CombinedOutput()
	if err != nil || !strings.Contains(string(out), "discussion browser passed") {
		t.Fatalf("Chrome: %v\n%s", err, out)
	}
}

const browserScenario = `
 async function account(id, name, token) {
   await page.evaluate(({id,name,token})=>{
     const expiry="2099-01-01T00:00:00Z";
     localStorage.setItem("zhiguang.auth",JSON.stringify({accessToken:token,accessTokenExpiresAt:expiry,refreshToken:"test",refreshTokenExpiresAt:expiry}));
     localStorage.setItem("zhiguang.user",JSON.stringify({id,name,skills:[]}));
   },{id,name,token});
 }
 async function openNotice(text) {
   await page.goto(origin+"/notifications");
   const notice=page.getByRole("link",{name:text});
   for (let attempt=0; attempt<4; attempt++) {
     try { await notice.waitFor({timeout:1500}); break; }
     catch (error) {
       if (attempt===3) throw error;
       await page.getByRole("button",{name:"刷新",exact:true}).click();
     }
   }
   await notice.click();
 }
 await page.goto(origin+"/post/21");
 await page.getByRole("link",{name:"登录后参与讨论"}).waitFor();
 await account("201","读者","test-reader");
 await page.reload();
 await page.getByLabel("评论内容").fill("这一步如何验证？");
 const created = page.waitForResponse(response => response.request().method() === "POST" && new URL(response.url()).pathname === "/api/v1/knowposts/21/comments");
 await page.getByRole("button",{name:"发送",exact:true}).click();
 const initial = await created;
 if (initial.status() !== 201) throw Error("comment write failed: " + await initial.text());
 await page.locator('[id^="comment-"] p').getByText("这一步如何验证？",{exact:true}).waitFor();
 await account("200","作者","test-author");
 await openNotice(/评论了你的知文/);
 await page.waitForURL("**/post/21?comment=*");
 await page.locator('[id^="comment-"] p').getByText("这一步如何验证？",{exact:true}).waitFor();
 await page.getByRole("button",{name:"回复",exact:true}).click();
 await page.getByLabel("评论内容").fill("先核对检查点，再回放日志。");
 const saved = page.waitForResponse(response => response.request().method() === "POST" && new URL(response.url()).pathname === "/api/v1/knowposts/21/comments");
 await page.getByRole("button",{name:"发送",exact:true}).click();
 const result = await saved;
 if (result.status() !== 201) throw Error("reply write failed: " + await result.text());
 await page.locator('[id^="comment-"] p').filter({hasText:"先核对检查点，再回放日志。"}).waitFor();
 await account("201","读者","test-reader");
 await openNotice(/回复了你的评论/);
 await page.waitForURL("**/post/21?comment=*");
 await page.locator('[data-highlight="true"]').getByText(/先核对检查点，再回放日志/).waitFor();
 await page.getByRole("link",{name:"站内消息",exact:true}).click();
 await page.getByText(/^已读 · /).waitFor();
 await page.setViewportSize({width:390,height:844});
 if (await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth)) throw Error("mobile inbox overflow");
 return "discussion browser passed";
`
