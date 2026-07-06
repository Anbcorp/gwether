package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	// TODO: Get rid of this one ?
	"github.com/anbcorp/gwether/mfdata"
	"github.com/anbcorp/gwether/mqtt"
	"github.com/anbcorp/gwether/rrd"
	"github.com/anbcorp/gwether/sched"
	"github.com/anbcorp/gwether/util"
	"github.com/sevlyar/go-daemon"
)

// mfPollIntervalSeconds is how often MFCollector.Run() polls MeteoFrance stations
const mfPollIntervalSeconds = 360

func run(broker string, rrdUpdater *rrd.RRDUpdater, username, password string, debug bool) {
	upd := mqtt.New(broker, rrdUpdater, username, password, debug)

	if err := upd.Start(); err != nil {
		log.Fatalf("Failed to start updater: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	<-ctx.Done()
	if debug {
		log.Println("Shutting down gracefully...")
	}
	upd.Stop()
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
	var rrdUpdater *rrd.RRDUpdater
	if *rrdDir == "" {
		log.Fatal("RRD directory must be specified with --rrd")
	} else {
		rrdUpdater = rrd.NewRRDUpdater(*rrdDir)
	}

	var mfTask sched.Task
	if len(stationsFlag) > 0 {
		stations := make([]int, len(stationsFlag))
		log.Printf("Stations to collect: %v", stationsFlag)
		for i, s := range stationsFlag {
			id, err := strconv.Atoi(s)
			if err != nil {
				log.Fatalf("Invalid --mfstation value %q: %v", s, err)
			}
			stations[i] = id
		}

		mfc := mfdata.NewMFCollector(stations, rrdUpdater)
		mfTask = sched.NewTask(mfPollIntervalSeconds, mfc.Run)
		log.Printf("Starting MeteoFrance collector task with interval %d seconds", mfPollIntervalSeconds)
		mfTask.Start()
	}

	run(*broker, rrdUpdater, *username, *password, *debugFlag)

	if len(stationsFlag) > 0 {
		mfTask.Stop()
	}
}
