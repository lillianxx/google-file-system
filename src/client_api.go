package main

// Client interface
type Client interface {
	// create an empty file. Returns an error if the request fails.
	Create(path string) error

	// delete an existing file. Returns an error if the request fails.
	Delete(path string) error

	//open the file.
	Open(path string) error

	//close the file.
	Close(path string) error

	//read the file.
	Read(path string, offset int, length int) ([]byte, error)

	//append content to the file
	RecordAppend(path string, data []byte) error
}
