package snapshot

import (
	"sync"

	"github.com/jackc/pgx/v5/pgtype"
)

// TypeDecoder decodes PostgreSQL text-format column values for a specific OID.
//
// Deprecated: Call (*pgtype.Map).TypeForOID directly instead.
type TypeDecoder struct {
	oid uint32
}

// Decode decodes column data using the provided typeMap, falling back to string(data)
// when the OID is not registered.
func (d *TypeDecoder) Decode(typeMap *pgtype.Map, data []byte) (interface{}, error) {
	if dt, ok := typeMap.TypeForOID(d.oid); ok {
		return dt.Codec.DecodeValue(typeMap, d.oid, pgtype.TextFormatCode, data)
	}
	return string(data), nil
}

// DecoderCache stores TypeDecoder instances keyed by PostgreSQL OID.
//
// Deprecated: (*pgtype.Map).TypeForOID is already a direct map lookup without reflection;
// use pgtype.Map directly instead.
type DecoderCache struct {
	cache map[uint32]*TypeDecoder
	mu    sync.RWMutex
}

// NewDecoderCache creates a new DecoderCache.
//
// Deprecated: Use (*pgtype.Map).TypeForOID directly instead.
func NewDecoderCache() *DecoderCache {
	return &DecoderCache{
		cache: make(map[uint32]*TypeDecoder, 50), // Pre-allocate for common types
	}
}

// Get retrieves or creates a decoder for the given OID
func (c *DecoderCache) Get(oid uint32) *TypeDecoder {
	// Fast path: read lock for cache hit
	c.mu.RLock()
	decoder, exists := c.cache[oid]
	c.mu.RUnlock()

	if exists {
		return decoder
	}

	// Slow path: write lock for cache miss
	c.mu.Lock()
	defer c.mu.Unlock()

	// Double-check after acquiring write lock (another goroutine may have added it)
	if decoder, exists := c.cache[oid]; exists {
		return decoder
	}

	// Create new decoder
	decoder = &TypeDecoder{oid: oid}
	c.cache[oid] = decoder
	return decoder
}

// Size returns the number of cached decoders
func (c *DecoderCache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.cache)
}
