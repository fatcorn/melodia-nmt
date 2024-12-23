package nmt

import (
	"sync"
	"time"
	//"fmt"
	"sync/atomic"
)

// GoroutinePool
type GoroutinePool struct {
	taskChan    chan func()
	taskSlice   []*func()
	waitGroup   sync.WaitGroup
	maxIndex    *atomic.Int32
	workerCount int
	exsitChan   chan struct{}
}

// NewGoroutinePool create new
func NewGoroutinePool(workerCount int, chanBuf int) *GoroutinePool {
	pool := &GoroutinePool{
		taskChan:    make(chan func(), chanBuf),
		taskSlice:   make([]*func(), chanBuf),
		maxIndex:    &atomic.Int32{},
		workerCount: workerCount,
		exsitChan:   make(chan struct{}),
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
			//time.Sleep(time.Nanosecond * 100)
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
	//t0 := time.Now()
	p.waitGroup.Add(1)
	//t1 := time.Now()
	//p.taskChan <- task
	//fmt.Printf("Submit spend time add %v, send chan %v\n", t1.Sub(t0).String(), time.Now().Sub(t1))
	p.taskSlice[index] = task
	p.maxIndex.Store(int32(index))
}

// Wait wait finish al tasks
func (p *GoroutinePool) Wait() {
	p.waitGroup.Wait()
}

// Close close task chan
func (p *GoroutinePool) Close() {
	close(p.exsitChan)
}
