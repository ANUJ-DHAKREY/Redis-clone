package resp

import "io"

type Writer struct {
	wr io.Writer
}

func NewWriter(w io.Writer) *Writer {
	return &Writer{wr: w}
}

func (w *Writer) Write(v Value) error {
	data := v.Marshal()
	_, err := w.wr.Write(data)
	return err
}
