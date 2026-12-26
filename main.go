package main

import (
	"database/sql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"log"
	"net"
	"net/http"
	"os"
	"scheduler/rpc"
	"strconv"
	"strings"
	"time"
)

func env(k, d string) string {
	if x := os.Getenv(k); x != "" {
		return x
	}
	return d
}
func num(k string, d string) int {
	n, e := strconv.Atoi(env(k, d))
	if e != nil || n < 1 {
		log.Fatal(k, " must be positive")
	}
	return n
}
func main() {
	if len(os.Args) < 2 || (os.Args[1] != "check" && len(os.Args) != 2) {
		log.Fatal("usage: scheduler migrate|api|scheduler|worker|check")
	}
	role := os.Args[1]
	tracing(role)
	dsn := os.Getenv("DATABASE_URL")
	if path, ok := os.LookupEnv("DATABASE_URL_FILE"); ok {
		raw, err := os.ReadFile(path)
		if err != nil {
			log.Fatal(err)
		}
		dsn = strings.TrimSpace(string(raw))
		if dsn == "" {
			log.Fatal("empty database secret")
		}
	}
	db, e := sql.Open("postgres", dsn)
	if e != nil {
		log.Fatal(e)
	}
	pool := num("DB_POOL", "4")
	db.SetMaxOpenConns(pool)
	db.SetMaxIdleConns(pool)
	defer db.Close()
	s := Store{db, time.Duration(num("LEASE_MS", "5000")) * time.Millisecond}
	host, _ := os.Hostname()
	switch role {
	case "migrate":
		_, e = db.Exec(schema)
	case "api":
		srv := http.Server{Addr: env("LISTEN", ":8080"), Handler: s.api(), ReadHeaderTimeout: 5 * time.Second}
		cfg, err := transportTLS()
		if err != nil {
			log.Fatal(err)
		}
		if cfg != nil {
			srv.Handler = s.protectedAPI()
			srv.TLSConfig = cfg
			e = srv.ListenAndServeTLS("", "")
		} else {
			e = srv.ListenAndServe()
		}
	case "scheduler":
		s.schedule(env("NODE_ID", host+"-"+strconv.Itoa(os.Getpid())), num("SLOTS", "32"))
	case "worker":
		workerOffset, e = time.ParseDuration(env("WORKER_CLOCK_OFFSET", "0s"))
		if e != nil {
			log.Fatal(e)
		}
		ln, err := net.Listen("tcp", env("LISTEN", ":9000"))
		if err != nil {
			log.Fatal(err)
		}
		cfg, err := transportTLS()
		if err != nil {
			log.Fatal(err)
		}
		var opts []grpc.ServerOption
		if cfg != nil {
			cfg.VerifyConnection = requirePeer("scheduler")
			opts = append(opts, grpc.Creds(credentials.NewTLS(cfg)))
		}
		g := grpc.NewServer(opts...)
		rpc.RegisterWorkerServer(g, &worker{s: s, slots: make(chan struct{}, num("SLOTS", "32"))})
		register("worker", env("ADVERTISE", host+":9000"))
		e = g.Serve(ln)
	case "check":
		e = s.checkArgs(os.Args[2:])
	default:
		log.Fatal("unknown role")
	}
	if e != nil {
		log.Fatal(e)
	}
}
