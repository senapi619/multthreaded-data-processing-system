package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

// Task represents a unit of work.
type Task struct {
	TaskID int
	Data   int
}

// SharedTaskQueue uses a Go channel as a concurrency-safe task queue.
type SharedTaskQueue struct {
	tasks chan Task
}

// NewSharedTaskQueue creates a new shared task queue.
func NewSharedTaskQueue(bufferSize int) *SharedTaskQueue {
	return &SharedTaskQueue{
		tasks: make(chan Task, bufferSize),
	}
}

// AddTask adds a task to the queue.
func (q *SharedTaskQueue) AddTask(task Task) {
	q.tasks <- task
}

// GetTask retrieves a task from the queue.
// The boolean returns false when the queue is closed and empty.
func (q *SharedTaskQueue) GetTask() (Task, bool) {
	task, ok := <-q.tasks
	return task, ok
}

// Close signals that no more tasks will be added.
// Workers will still finish all tasks already in the channel.
func (q *SharedTaskQueue) Close() {
	close(q.tasks)
}

// ResultWriter safely writes task results to a shared output file.
type ResultWriter struct {
	file   *os.File
	writer *bufio.Writer
	mu     sync.Mutex
}

// NewResultWriter creates a result writer.
func NewResultWriter(filename string) (*ResultWriter, error) {
	file, err := os.Create(filename)
	if err != nil {
		return nil, fmt.Errorf("could not create output file: %w", err)
	}

	return &ResultWriter{
		file:   file,
		writer: bufio.NewWriter(file),
	}, nil
}

// WriteResult writes a successful task result to the file.
func (rw *ResultWriter) WriteResult(workerID int, task Task, result int) error {
	rw.mu.Lock()
	defer rw.mu.Unlock()

	_, err := rw.writer.WriteString(
		fmt.Sprintf("SUCCESS: Worker %d processed Task %d: input=%d result=%d\n",
			workerID, task.TaskID, task.Data, result),
	)
	if err != nil {
		return fmt.Errorf("could not write result: %w", err)
	}

	if err := rw.writer.Flush(); err != nil {
		return fmt.Errorf("could not flush result: %w", err)
	}

	return nil
}

// WriteError writes a failed task record to the file.
func (rw *ResultWriter) WriteError(workerID int, task Task, processErr error) error {
	rw.mu.Lock()
	defer rw.mu.Unlock()

	_, err := rw.writer.WriteString(
		fmt.Sprintf("FAILED: Worker %d failed Task %d: input=%d error=%v\n",
			workerID, task.TaskID, task.Data, processErr),
	)
	if err != nil {
		return fmt.Errorf("could not write error result: %w", err)
	}

	if err := rw.writer.Flush(); err != nil {
		return fmt.Errorf("could not flush error result: %w", err)
	}

	return nil
}

// Close flushes the buffer and closes the file.
func (rw *ResultWriter) Close() error {
	rw.mu.Lock()
	defer rw.mu.Unlock()

	if rw.writer != nil {
		if err := rw.writer.Flush(); err != nil {
			return fmt.Errorf("could not flush writer: %w", err)
		}
	}

	if rw.file != nil {
		if err := rw.file.Close(); err != nil {
			return fmt.Errorf("could not close file: %w", err)
		}
	}

	return nil
}

// Worker retrieves tasks from the shared queue, processes them,
// and writes success or failure records to the shared output file.
func Worker(id int, queue *SharedTaskQueue, writer *ResultWriter, wg *sync.WaitGroup) {
	defer wg.Done()

	log.Printf("Worker %d started.", id)

	processedCount := 0
	errorCount := 0

	for {
		task, ok := queue.GetTask()
		if !ok {
			break
		}

		log.Printf("Worker %d picked up Task %d.", id, task.TaskID)

		result, err := processTask(task)
		if err != nil {
			log.Printf("Worker %d error processing Task %d: %v", id, task.TaskID, err)

			writeErr := writer.WriteError(id, task, err)
			if writeErr != nil {
				log.Printf("Worker %d error writing failure record for Task %d: %v",
					id, task.TaskID, writeErr)
			}

			errorCount++
			continue
		}

		err = writer.WriteResult(id, task, result)
		if err != nil {
			log.Printf("Worker %d error writing result for Task %d: %v", id, task.TaskID, err)
			errorCount++
			continue
		}

		processedCount++
		log.Printf("Worker %d completed Task %d.", id, task.TaskID)
	}

	log.Printf("Worker %d finished. Processed %d successful tasks with %d errors.",
		id, processedCount, errorCount)
}

// processTask simulates computational work.
func processTask(task Task) (int, error) {
	time.Sleep(100 * time.Millisecond)

	if task.Data < 0 {
		return 0, fmt.Errorf("negative data is not allowed: %d", task.Data)
	}

	return task.Data * task.Data, nil
}

// displayResults reads and prints the output file.
func displayResults(filename string) {
	fmt.Printf("\n--- Results from %s ---\n", filename)

	file, err := os.Open(filename)
	if err != nil {
		log.Printf("Error opening results file: %v", err)
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)

	totalRecords := 0
	successCount := 0
	failedCount := 0

	for scanner.Scan() {
		line := scanner.Text()
		fmt.Println(line)

		totalRecords++

		if len(line) >= 7 && line[:7] == "SUCCESS" {
			successCount++
		} else if len(line) >= 6 && line[:6] == "FAILED" {
			failedCount++
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error reading results file: %v", err)
	}

	fmt.Printf("\nTotal task records written: %d\n", totalRecords)
	fmt.Printf("Successful tasks: %d\n", successCount)
	fmt.Printf("Failed tasks: %d\n", failedCount)
}

func main() {
	const (
		numWorkers = 5
		numTasks   = 20
		outputFile = "results.txt"
		bufferSize = 10
	)

	log.SetFlags(log.Ltime | log.Lmicroseconds)

	fmt.Println("=== Go Multi-threaded Data Processing System ===")
	fmt.Printf("Workers: %d, Tasks: %d\n\n", numWorkers, numTasks)

	queue := NewSharedTaskQueue(bufferSize)

	writer, err := NewResultWriter(outputFile)
	if err != nil {
		log.Printf("Error creating result writer: %v", err)
		return
	}

	var wg sync.WaitGroup

	// Start worker goroutines.
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go Worker(i, queue, writer, &wg)
	}

	log.Println("--- Adding tasks to queue ---")

	// Add tasks to the shared queue.
	for i := 1; i <= numTasks; i++ {
		data := i * 10

		// Every 5th task intentionally has invalid data
		// to demonstrate Go error handling.
		if i%5 == 0 {
			data = -i
		}

		task := Task{
			TaskID: i,
			Data:   data,
		}

		queue.AddTask(task)
		log.Printf("Main added Task %d with data %d.", task.TaskID, task.Data)
	}

	log.Println("--- No more tasks will be added. Closing queue. ---")
	queue.Close()

	// Wait for all workers to finish.
	wg.Wait()

	// Close the writer before reading the output file.
	err = writer.Close()
	if err != nil {
		log.Printf("Error closing result writer: %v", err)
		return
	}

	fmt.Printf("\nAll workers completed. Results saved to %s\n", outputFile)

	displayResults(outputFile)
}
