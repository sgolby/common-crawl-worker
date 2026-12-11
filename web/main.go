// web/main.go - common-crawl-appbite: a small web UI for the Common Crawl worker.
//
// Three pages: page totals (is a domain in Common Crawl, roughly how big, and its
// CDX record count), collect (download a domain's WARC files, or one page's WARC
// record), and reports. The UI only writes job rows and reads status; the worker
// (common-crawl/cmd/common-crawl-worker) does the work.
//
// Environment (from the process environment, or an .env file via -env-file):
//
//	DB_HOST DB_PORT DB_USER DB_PASSWORD DB_NAME   database connection (required)
//	COMMON_CRAWL_WEB_USER                         login user name (required)
//	COMMON_CRAWL_WEB_PASSWORD                     login password (required)
//	COMMON_CRAWL_WEB_ADDR                         listen address (default 127.0.0.1:8088)
//	COMMON_CRAWL_WARC_DIR                         WARC root, segments under <dir>/segments (default /var/warc)
//	COMMON_CRAWL_INDEX                            index cache root (default /var/warc/indexes)
//	COMMON_CRAWL_API_SECRET                       fallback secret for worker control calls
package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"embed"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"gosearchtools/config"
	"gosearchtools/datastore"
	mysqlstore "gosearchtools/datastore/mysql"
)

//go:embed static
var staticFS embed.FS

const version = "v1.00.0001"

type server struct {
	db       *sql.DB
	warcBase string // directory holding <host>/<crawl>/ download folders
	indexDir string // directory holding collinfo.json and CC-MAIN-* index caches
	user     string
	pass     string
	secret   string // fallback worker API secret
}

func main() {
	envFile := flag.String("env-file", "", "path to a file of KEY=VALUE environment settings")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("common-crawl-appbite", version)
		return
	}

	config.LoadEnv(*envFile)

	s := &server{
		user:   os.Getenv("COMMON_CRAWL_WEB_USER"),
		pass:   os.Getenv("COMMON_CRAWL_WEB_PASSWORD"),
		secret: os.Getenv("COMMON_CRAWL_API_SECRET"),
	}
	if s.user == "" || s.pass == "" {
		log.Fatal("COMMON_CRAWL_WEB_USER and COMMON_CRAWL_WEB_PASSWORD must be set")
	}

	warcRoot := os.Getenv("COMMON_CRAWL_WARC_DIR")
	if warcRoot == "" {
		warcRoot = "/var/warc"
	}
	s.warcBase = filepath.Join(warcRoot, "segments")
	s.indexDir = os.Getenv("COMMON_CRAWL_INDEX")
	if s.indexDir == "" {
		s.indexDir = "/var/warc/indexes"
	}

	cfg := datastore.MySQLFromEnv()
	if cfg.Host == "" || cfg.Name == "" {
		log.Fatal("DB_HOST and DB_NAME must be set")
	}
	openCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	db, err := mysqlstore.Open(openCtx, cfg)
	cancel()
	if err != nil {
		log.Fatalf("database: %v", err)
	}
	defer db.Close()
	s.db = db

	addr := os.Getenv("COMMON_CRAWL_WEB_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8088"
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("common-crawl-appbite %s listening on %s", version, addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/admin/servers/common-crawl-page-totals", http.StatusFound)
	})
	mux.HandleFunc("GET /admin/servers/common-crawl-page-totals", s.page("static/page-totals.html"))
	mux.HandleFunc("GET /admin/servers/common-crawl-collect", s.page("static/collect.html"))
	mux.HandleFunc("GET /admin/servers/common-crawl-jobs", s.page("static/jobs.html"))
	mux.HandleFunc("GET /admin/servers/common-crawl-gathers", s.page("static/gathers.html"))
	mux.HandleFunc("GET /admin/servers/common-crawl-gather", s.page("static/gather.html"))
	mux.Handle("GET /static/", http.FileServerFS(staticFS))

	mux.HandleFunc("POST /api/page-estimate", s.handleProbe)
	mux.HandleFunc("POST /api/cdx-total", s.handleCDXTotal)
	mux.HandleFunc("POST /api/collect-domain", s.handleCollectDomain)
	mux.HandleFunc("POST /api/collect-url", s.handleCollectURL)
	mux.HandleFunc("GET /api/job/{id}", s.handleJob)
	mux.HandleFunc("POST /api/job/{id}/cancel", s.handleCancelJob)
	mux.HandleFunc("POST /api/job/{id}/requeue", s.handleRequeueJob)
	mux.HandleFunc("POST /api/gather/enqueue", s.handleGatherEnqueue)
	mux.HandleFunc("POST /api/gather/cancel", s.handleGatherCancel)
	mux.HandleFunc("GET /api/gather/list", s.handleGatherList)
	mux.HandleFunc("GET /api/gather/detail", s.handleGatherDetail)
	mux.HandleFunc("GET /api/gather/urls", s.handleGatherURLs)
	mux.HandleFunc("GET /api/gather/log", s.handleGatherLog)
	mux.HandleFunc("GET /api/page-totals", s.handlePageTotals)
	mux.HandleFunc("GET /api/downloads", s.handleDownloads)
	mux.HandleFunc("GET /api/crawl-ids", s.handleCrawlIDs)
	mux.HandleFunc("GET /download/{host}/{crawl}/{name}", s.handleDownload)

	// Basic auth is sent by the browser automatically, so POSTs started by another
	// web site are rejected here.
	return http.NewCrossOriginProtection().Handler(s.requireAuth(mux))
}

// requireAuth wraps every route in HTTP basic auth.
func (s *server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		userOK := subtle.ConstantTimeCompare([]byte(u), []byte(s.user)) == 1
		passOK := subtle.ConstantTimeCompare([]byte(p), []byte(s.pass)) == 1
		if !ok || !userOK || !passOK {
			w.Header().Set("WWW-Authenticate", `Basic realm="common-crawl-appbite"`)
			http.Error(w, "sign in required", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// page serves one embedded HTML file.
func (s *server) page(name string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, err := staticFS.ReadFile(name)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(b)
	}
}

// safeName reports whether s is a single path element with no separators.
func safeName(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, `/\`) && !strings.Contains(s, "\x00")
}
