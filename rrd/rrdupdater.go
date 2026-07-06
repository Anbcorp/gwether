package rrd

import (
	"os"
	"sync"

	"github.com/ziutek/rrd"
)

type RRDUpdater struct {
	RRDDir   string
	updaters map[string]*rrd.Updater
	mutex    sync.RWMutex
}

func NewRRDUpdater(rrdDir string) *RRDUpdater {
	return &RRDUpdater{
		RRDDir:   rrdDir,
		updaters: make(map[string]*rrd.Updater),
	}
}

// Given an RRD filename, this function returns the corresponding rrd.Updater.
// If the updater does not exist yet, it creates a new one and stores it in the map.
// rrdFilename is the name of the RRD file (not the full path), and the function constructs the full path using RRDDir.
func (ru *RRDUpdater) GetUpdater(rrdFilename string) *rrd.Updater {
	rrdFile := ru.RRDDir + string(os.PathSeparator) + rrdFilename

	ru.mutex.RLock()
	rrdUpdater, exists := ru.updaters[rrdFile]
	ru.mutex.RUnlock()

	if exists {
		return rrdUpdater
	}

	ru.mutex.Lock()
	defer ru.mutex.Unlock()

	// Double-check if the updater was created while acquiring the write lock
	rrdUpdater, exists = ru.updaters[rrdFile]
	if !exists {
		rrdUpdater = rrd.NewUpdater(rrdFile)
		ru.updaters[rrdFile] = rrdUpdater
	}

	return rrdUpdater
}
