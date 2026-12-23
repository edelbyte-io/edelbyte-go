package ingestclient

// refused reports whether ie is an SDK refusal before any request, as manifest.errors.ported puts this SDK in: the
// client origin, permanent, no status and no request id.
func refused(ie *IngestError) bool {
	return ie.StatusCode == 0 && ie.Origin() == OriginClient && ie.Permanent() && ie.RequestID == ""
}
