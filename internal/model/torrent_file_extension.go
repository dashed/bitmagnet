package model

// EffectiveExtension returns the canonical path-derived extension for a file,
// ignoring any empty or stale stored Extension field.
func (f TorrentFile) EffectiveExtension() NullString {
	return FileExtensionFromPath(f.Path)
}
