package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"infershift/internal/api"
	"infershift/internal/application"
	"infershift/internal/control"
	"infershift/internal/insights"
	"infershift/internal/lab"
	"infershift/internal/notification"
	"infershift/internal/transport"
)

func main() {
	port := flag.String("port", "4180", "loopback port")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	s, err := lab.Seed(ctx)
	if err != nil {
		log.Fatal(err)
	}
	s.Archive = insights.Archive
	for _, seed := range []func(context.Context, *control.Service) error{lab.SeedCompute, lab.SeedRouting, lab.SeedInsights} {
		if err := seed(ctx, s); err != nil {
			log.Fatal(err)
		}
	}
	handler, err := transport.WithConsole(api.Server{Service: s, Auth: lab.Auth{}, Lab: true, Modules: append(application.Modules(), notification.Relay{}.Register)}.Handler(), "web/dist")
	if err != nil {
		log.Fatal(err)
	}
	addr := "127.0.0.1:" + *port
	server := http.Server{Addr: addr, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 7 * time.Second, WriteTimeout: 45 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if r.Host != addr || origin != "" && origin != "http://"+addr {
			http.Error(w, "forbidden", 403)
			return
		}
		handler.ServeHTTP(w, r)
	})}
	var wg sync.WaitGroup
	wg.Go(func() { application.Run(ctx, s) })
	wg.Go(func() { s.Run(ctx, "plan", 2, s.Compute) })
	wg.Go(func() {
		timer := time.NewTicker(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				server.Close()
				return
			case <-timer.C:
				for _, tick := range []func(context.Context, *control.Service) error{lab.Tick, lab.TickCompute, lab.TickRouting} {
					if err := tick(ctx, s); err != nil {
						log.Print(err)
					}
				}
			}
		}
	})
	log.Printf("local replay http://%s", addr)
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		log.Print(err)
	}
	cancel()
	wg.Wait()
}
