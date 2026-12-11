package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"shmfolio/internal/control"
)

func (a application) call(ctx context.Context, args []string) error {
	flags := a.flags("call")
	var e endpoint
	e.add(flags)
	var request control.Request
	flags.StringVar(&request.Op, "op", "status", "control operation")
	flags.StringVar(&request.Subscriber, "subscriber", "", "subscriber name")
	flags.StringVar(&request.Session, "session", "", "subscriber or snapshot ticket")
	flags.StringVar(&request.Token, "token", "", "loan ticket")
	flags.StringVar(&request.Ticket, "ticket", "", "snapshot ticket")
	flags.StringVar(&request.Label, "label", "", "optional snapshot label")
	flags.Uint64Var(&request.Next, "next", 0, "starting sequence, zero follows the head")
	flags.Uint64Var(&request.Through, "through", 0, "acknowledgment or prune boundary")
	flags.Uint64Var(&request.After, "after", 0, "event ID already seen or snapshot slot cursor")
	flags.IntVar(&request.Count, "count", 0, "page, event or snapshot segment limit")
	flags.IntVar(&request.From, "from", 0, "first physical slot of a snapshot segment")
	flags.IntVar(&request.Offset, "offset", 0, "alias for -from on a snapshot segment")
	flags.IntVar(&request.Cursor, "cursor", 0, "snapshot segment cursor")
	flags.IntVar(&request.Size, "size", 0, "alias for -count on a snapshot segment")
	flags.StringVar(&request.Kind, "kind", "", "event kind")
	layout := layoutFlags(flags, 16)
	raw := flags.String("json", "", "complete JSON request (use - for stdin)")
	pretty := flags.Bool("pretty", false, "indent the JSON result")
	if err := parse(flags, args); err != nil {
		return err
	}
	if request.Op == control.Rotate {
		request.Layout = *layout
	}
	if *raw != "" {
		var data []byte
		var err error
		if *raw == "-" {
			data, err = readLimit(a.stdin, control.FrameLimit)
		} else {
			data = []byte(*raw)
		}
		if err != nil {
			return err
		}
		request = control.Request{}
		if err := control.Decode(data, &request); err != nil {
			return err
		}
	}
	response, err := e.client().Call(ctx, request)
	if response.Protocol != 0 {
		encoder := json.NewEncoder(a.stdout)
		if *pretty {
			encoder.SetIndent("", "  ")
		}
		if writeErr := encoder.Encode(response); writeErr != nil {
			return writeErr
		}
	}
	return err
}

func readLimit(r io.Reader, size int) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, int64(size)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > size {
		return nil, fmt.Errorf("input exceeds %d bytes", size)
	}
	return data, nil
}

func inputArg(stdin io.Reader, path string) (io.Reader, func() error, error) {
	if path == "" || path == "-" {
		return stdin, func() error { return nil }, nil
	}
	if strings.IndexByte(path, 0) >= 0 {
		return nil, nil, fmt.Errorf("invalid input path")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return file, file.Close, nil
}
