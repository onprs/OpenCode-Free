package main

import (
	"bytes"
	"io"
	"os"
	"time"
)

func main() {
	input, err := io.ReadAll(os.Stdin)
	if err != nil {
		_, _ = os.Stderr.WriteString(err.Error())
		os.Exit(2)
	}
	metadata, body, found := bytes.Cut(input, []byte{'\n'})
	expected := `{"url":"https://upstream.example/v1/chat/completions","method":"POST","headers":{"X-Opencode-Request":"msg_aaaaaaaaaaaa1234567890abcd"},"proxy":"http://127.0.0.1:7897"}`
	if !found || string(metadata) != expected || string(body) != "payload-\u4f60\u597d" {
		_, _ = os.Stderr.WriteString("metadata or request body corrupted")
		os.Exit(3)
	}
	if os.Getenv("BUN_HELPER_MODE") == "wait_header" {
		time.Sleep(20 * time.Second)
		return
	}
	preamble := `{"status":200,"statusText":"OK","headers":{"content-type":"text/event-stream"}}` + "\n"
	if os.Getenv("BUN_HELPER_MODE") == "hang" {
		_, _ = io.WriteString(os.Stdout, preamble)
		time.Sleep(20 * time.Second)
		return
	}
	_, _ = io.WriteString(os.Stdout, preamble+"data: first\n\ndata: [DONE]\n\n")
}
