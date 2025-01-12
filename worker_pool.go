package nmt

import (
	"sync"
	"sync/atomic"
	"time"
)

// GoroutinePool provides workers to finish some tasks
type GoroutinePool struct {
	taskSlice   []*func()
	waitGroup   sync.WaitGroup
	maxIndex    *atomic.Int32
	workerCount int
	existChan   chan struct{}
}

// NewGoroutinePool create new
func NewGoroutinePool(workerCount int, chanBuf int) *GoroutinePool {
	pool := &GoroutinePool{
		taskSlice:   make([]*func(), chanBuf),
		maxIndex:    &atomic.Int32{},
		workerCount: workerCount,
		existChan:   make(chan struct{}),
	}
	pool.maxIndex.Store(-1)

	// start worker
	for i := 0; i < workerCount; i++ {
		go pool.worker(i)
	}

	return pool
}

// worker do task
func (p *GoroutinePool) worker(workerNum int) {
	var nextIndex = workerNum
	for {
		maxTaskIndex := p.maxIndex.Load()
		if int(maxTaskIndex)+1 > nextIndex {
			task := p.taskSlice[nextIndex]
			(*task)()
			p.waitGroup.Done()
			nextIndex += p.workerCount
		} else {
			time.Sleep(time.Nanosecond * 50)
		}
		if nextIndex >= len(p.taskSlice) {
			break
		}

	}
}

// Submit submit task
func (p *GoroutinePool) Submit(task *func(), index int) {
	p.waitGroup.Add(1)
	p.taskSlice[index] = task
	p.maxIndex.Store(int32(index))
}

// Wait wait finish al tasks
func (p *GoroutinePool) Wait() {
	p.waitGroup.Wait()
}

// Close task chan
func (p *GoroutinePool) Close() {
	close(p.existChan)
}
