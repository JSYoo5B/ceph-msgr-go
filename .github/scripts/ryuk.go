// Command ryuk prints the reaper image selected by the tested fixture module.
package main

import (
	"fmt"

	"github.com/testcontainers/testcontainers-go"
)

func main() {
	fmt.Println(testcontainers.ReaperDefaultImage)
}
