package main

import (
	"fmt"
	"log"
	"os"
	"time"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

func main() {
	addr := "127.0.0.1:5555"
	if len(os.Args) > 1 {
		addr = os.Args[1]
	}
	c, err := beat.Connect(addr, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	if err := c.Set("greeting", "hello"); err != nil {
		log.Fatal(err)
	}
	v, found, err := c.Get("greeting")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("greeting = %s (found=%v)\n", v, found)
	total, err := c.Incr("visits")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("visits = %d\n", total)
}
