package httpapi

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"strings"
)

func (a *API) importFile(w http.ResponseWriter, r *http.Request) {
	if _, err := query(r); err != nil {
		writeError(w, 400, "invalid_query", "Query parameters are not supported")
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "multipart/form-data" {
		writeError(w, 415, "unsupported_media_type", "Expected multipart/form-data")
		return
	}
	if r.ContentLength > MaxRequestBytes {
		writeError(w, 413, "file_too_large", "Upload exceeds the request limit")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
	reader, err := r.MultipartReader()
	if err != nil {
		writeError(w, 400, "invalid_multipart", "Multipart boundary is missing or invalid")
		return
	}
	var filename, format string
	var raw []byte
	found := false
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			uploadError(w, err)
			return
		}
		if found || part.FormName() != "file" || part.FileName() == "" {
			part.Close()
			writeError(w, 400, "invalid_multipart", "Exactly one file part named file is required")
			return
		}
		found = true
		filename = part.FileName()
		switch strings.ToLower(filepath.Ext(filename)) {
		case ".json":
			format = "json"
		case ".jsonl":
			format = "jsonl"
		default:
			part.Close()
			writeError(w, 422, "unsupported_format", "Only .json and .jsonl files are supported")
			return
		}
		raw, err = io.ReadAll(io.LimitReader(part, MaxFileBytes+1))
		if len(raw) > MaxFileBytes {
			writeError(w, 413, "file_too_large", "File exceeds 10 MiB")
			return
		}
		if err != nil {
			uploadError(w, err)
			return
		}
		if err = part.Close(); err != nil {
			uploadError(w, err)
			return
		}
	}
	if _, err = io.Copy(io.Discard, r.Body); err != nil {
		uploadError(w, err)
		return
	}
	if !found || len(raw) == 0 {
		writeError(w, 400, "missing_file", "A nonempty file is required")
		return
	}
	id, err := a.opts.Store.CreateImport(r.Context(), filename, format, raw)
	if err != nil {
		a.storeError(w, err)
		return
	}
	w.Header().Set("Location", "/api/v1/imports/"+id)
	writeJSON(w, http.StatusAccepted, map[string]string{"jobId": id})
}

func uploadError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, 413, "file_too_large", "Upload exceeds the request limit")
		return
	}
	writeError(w, 400, "invalid_multipart", "Multipart upload is incomplete or invalid")
}

func (a *API) getImport(w http.ResponseWriter, r *http.Request) {
	if _, err := query(r); err != nil {
		writeError(w, 400, "invalid_query", "Query parameters are not supported")
		return
	}
	job, err := a.opts.Store.GetImport(r.Context(), r.PathValue("id"))
	if err != nil {
		a.storeError(w, err)
		return
	}
	if job.TraceIDs == nil {
		job.TraceIDs = []string{}
	}
	if job.Error != "" {
		job.Error = "Import processing failed; inspect server logs for details"
	}
	writeJSON(w, 200, job)
}
