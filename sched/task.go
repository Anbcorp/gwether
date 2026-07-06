package sched

import "time"

type Task struct {
	Ticker *time.Ticker
	Done   chan bool
	Fn     func()
}

func NewTask(seconds int, fn func()) Task {
	var T Task

	T.Ticker = time.NewTicker(time.Duration(seconds) * time.Second)
	T.Done = make(chan bool)
	T.Fn = fn

	return T
}

func (task Task) Update() {
	if task.Fn != nil {
		task.Fn()
	}
}

func (task Task) Run() {
	for {
		select {
		case <-task.Done:
			task.Ticker.Stop()
			return
		case <-task.Ticker.C:
			task.Update()
		}
	}
}

func (task Task) Start() {
	go task.Run()
}

func (task Task) Stop() {
	task.Done <- true
}
