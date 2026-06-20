# Multi-threaded Data Processing System

## Project Overview

This project implements a multi-threaded data processing system in both Java and Go. The system uses multiple workers to process tasks from a shared queue and write the results to a shared output file.

Each task contains a task ID and an input value. The worker processes the task by squaring the input value. Some tasks intentionally contain negative input values to demonstrate error handling.

## Author
Bigyan Devkota

## Languages Used

- Java
- Go

## Repository Structure

```text
multi-threaded-data-processing-system/
├── java-app/
│   ├── DataProcessingSystem.java
│   └── results.txt
├── go-app/
│   ├── main.go
│   └── results.txt
└── README.md
```

## Java Implementation

The Java version uses:

- Multiple worker threads
- A shared task queue
- ReentrantLock and Condition for synchronization
- try-catch blocks for exception handling
- A shared results.txt file for output

### How to Run Java

```bash
cd java-app
javac DataProcessingSystem.java
java DataProcessingSystem
```

## Go Implementation

The Go version uses:

- Goroutines as workers
- A buffered channel as the shared task queue
- sync.WaitGroup to wait for workers to finish
- sync.Mutex to protect shared file writing
- Returned error values for error handling
- defer for resource cleanup

### Go Installation Note

Go must be installed before running the Go application. If Go is not installed or not added to the system PATH, the terminal may show an error such as `go command not recognized`.

Download and install Go from the official Go website, then reopen the terminal and verify the installation:

```bash
go version
```

### How to Run Go

```bash
cd go-app
go run main.go
```

## Sample Result Summary

Both implementations process 20 total tasks.

Expected result:

```text
Total task records written: 20
Successful tasks: 16
Failed tasks: 4
```

Tasks 5, 10, 15, and 20 intentionally fail because they contain negative input values. These failed tasks are logged and written to the results file so all tasks are accounted for.

## Notes

The order of task output may be different each time the program runs. This is normal because multiple workers process tasks at the same time.