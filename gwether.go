package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	// TODO: Get rid of this one ?
	"github.com/anbcorp/gwether/updater"
	"github.com/anbcorp/gwether/util"
	"github.com/sevlyar/go-daemon"
)

func run(broker, rrdDir, username, password string, debug bool) {
	u := updater.New(broker, rrdDir, username, password, debug)

	if err := u.Start(); err != nil {
		log.Fatalf("Failed to start updater: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	<-ctx.Done()
	if debug {
		log.Println("Shutting down gracefully...")
	}
	u.Stop()
}

func usage() {
	fmt.Fprintf(flag.CommandLine.Output(), `Usage: rrd-writer [options]

Options:
`)
	flag.PrintDefaults()
}

func main() {
	var stationsFlag util.ArrayFlags
	daemonize := flag.Bool("daemon", false, "Run as daemon")
	debugFlag := flag.Bool("debug", false, "Enable debug logging")
	broker := flag.String("broker", "tcp://localhost:1883", "MQTT broker address")
	rrdDir := flag.String("rrd", "", "rrd files directory")
	username := flag.String("username", "", "MQTT username")
	password := flag.String("password", "", "MQTT password")
	help := flag.Bool("help", false, "Show help message")

	flag.Var(&stationsFlag, "mfstation", "Add a MF station to collect, can be added multiple times")

	flag.Usage = usage
	flag.Parse()

	if *help {
		flag.Usage()
		os.Exit(0)
	}

	if *daemonize {
		cntxt := &daemon.Context{
			PidFileName: "rrd-writer.pid",
			PidFilePerm: 0o644,
			LogFileName: "rrd-writer.log",
			LogFilePerm: 0o640,
			WorkDir:     "./",
			Umask:       0o27,
		}

		d, err := cntxt.Reborn()
		if err != nil {
			log.Fatalf("Failed to daemonize: %v", err)
		}
		if d != nil {
			return
		}
		defer cntxt.Release()
	}

	run(*broker, *rrdDir, *username, *password, *debugFlag)
}
