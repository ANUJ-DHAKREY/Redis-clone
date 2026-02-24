package store

import (
	"hash/fnv"
	"math/rand"
	"strings"
	"sync"
	"time"
)

const (
	numShards        = 64
	expiryTickRate   = 100 * time.Millisecond
	expirySampleSize = 20
	expiryThreshold  = 0.25
)

type EntryType int

const (
	TypeString EntryType = iota
	TypeList
	TypeSet
	TypeHash
)

type Entry struct {
	Type      EntryType
	Value     string
	List      []string
	Set       map[string]struct{}
	Hash      map[string]string
	ExpiresAt time.Time
}

func (e *Entry) IsExpired() bool {
	if e.ExpiresAt.IsZero() {
		return false
	}
	return time.Now().After(e.ExpiresAt)
}

func (e *Entry) TTL() time.Duration {
	if e.ExpiresAt.IsZero() {
		return -1
	}
	rem := time.Until(e.ExpiresAt)
	if rem <= 0 {
		return -2
	}
	return rem
}

type shard struct {
	mu   sync.RWMutex
	data map[string]*Entry
}

func newShard() *shard {
	return &shard{data: make(map[string]*Entry)}
}

// Store is a sharded, concurrent, in-memory key-value store.
// Keys are distributed across shards using FNV-1a hashing for minimal
// lock contention under concurrent workloads.
type Store struct {
	shards  [numShards]*shard
	closeCh chan struct{}
}

func New() *Store {
	s := &Store{closeCh: make(chan struct{})}
	for i := range s.shards {
		s.shards[i] = newShard()
	}
	go s.activeExpiry()
	return s
}

func (s *Store) Close() {
	close(s.closeCh)
}

func (s *Store) getShard(key string) *shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	return s.shards[h.Sum32()%numShards]
}

// --- String operations ---

func (s *Store) Set(key, value string, ttl time.Duration) {
	sh := s.getShard(key)
	sh.mu.Lock()
	entry := &Entry{Type: TypeString, Value: value}
	if ttl > 0 {
		entry.ExpiresAt = time.Now().Add(ttl)
	}
	sh.data[key] = entry
	sh.mu.Unlock()
}

func (s *Store) SetNX(key, value string, ttl time.Duration) bool {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.data[key]; ok && !e.IsExpired() {
		return false
	}
	entry := &Entry{Type: TypeString, Value: value}
	if ttl > 0 {
		entry.ExpiresAt = time.Now().Add(ttl)
	}
	sh.data[key] = entry
	return true
}

func (s *Store) SetXX(key, value string, ttl time.Duration) bool {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		if ok && e.IsExpired() {
			delete(sh.data, key)
		}
		return false
	}
	entry := &Entry{Type: TypeString, Value: value}
	if ttl > 0 {
		entry.ExpiresAt = time.Now().Add(ttl)
	}
	sh.data[key] = entry
	return true
}

func (s *Store) Get(key string) (string, bool) {
	sh := s.getShard(key)
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()
	if !ok {
		return "", false
	}
	if e.IsExpired() {
		sh.mu.Lock()
		if e2, ok2 := sh.data[key]; ok2 && e2.IsExpired() {
			delete(sh.data, key)
		}
		sh.mu.Unlock()
		return "", false
	}
	if e.Type != TypeString {
		return "", false
	}
	return e.Value, true
}

func (s *Store) GetEntry(key string) (*Entry, bool) {
	sh := s.getShard(key)
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if e.IsExpired() {
		sh.mu.Lock()
		if e2, ok2 := sh.data[key]; ok2 && e2.IsExpired() {
			delete(sh.data, key)
		}
		sh.mu.Unlock()
		return nil, false
	}
	return e, true
}

func (s *Store) Del(keys ...string) int {
	count := 0
	for _, key := range keys {
		sh := s.getShard(key)
		sh.mu.Lock()
		if _, ok := sh.data[key]; ok {
			delete(sh.data, key)
			count++
		}
		sh.mu.Unlock()
	}
	return count
}

func (s *Store) Exists(keys ...string) int {
	count := 0
	for _, key := range keys {
		if _, ok := s.GetEntry(key); ok {
			count++
		}
	}
	return count
}

func (s *Store) Type(key string) string {
	e, ok := s.GetEntry(key)
	if !ok {
		return "none"
	}
	switch e.Type {
	case TypeString:
		return "string"
	case TypeList:
		return "list"
	case TypeSet:
		return "set"
	case TypeHash:
		return "hash"
	default:
		return "none"
	}
}

func (s *Store) Keys(pattern string) []string {
	var result []string
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, e := range sh.data {
			if !e.IsExpired() && matchGlob(pattern, k) {
				result = append(result, k)
			}
		}
		sh.mu.RUnlock()
	}
	return result
}

func (s *Store) DBSize() int {
	total := 0
	for _, sh := range s.shards {
		sh.mu.RLock()
		for _, e := range sh.data {
			if !e.IsExpired() {
				total++
			}
		}
		sh.mu.RUnlock()
	}
	return total
}

func (s *Store) FlushDB() {
	for _, sh := range s.shards {
		sh.mu.Lock()
		sh.data = make(map[string]*Entry)
		sh.mu.Unlock()
	}
}

// --- TTL operations ---

func (s *Store) Expire(key string, ttl time.Duration) bool {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		return false
	}
	e.ExpiresAt = time.Now().Add(ttl)
	return true
}

func (s *Store) Persist(key string) bool {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		return false
	}
	if e.ExpiresAt.IsZero() {
		return false
	}
	e.ExpiresAt = time.Time{}
	return true
}

func (s *Store) GetTTL(key string) time.Duration {
	e, ok := s.GetEntry(key)
	if !ok {
		return -2
	}
	return e.TTL()
}

// --- Numeric operations ---

func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if ok && e.IsExpired() {
		delete(sh.data, key)
		ok = false
	}

	var current int64
	if ok {
		if e.Type != TypeString {
			return 0, ErrWrongType
		}
		var err error
		current, err = parseInt64(e.Value)
		if err != nil {
			return 0, ErrNotInteger
		}
		current += delta
		e.Value = formatInt64(current)
	} else {
		current = delta
		sh.data[key] = &Entry{Type: TypeString, Value: formatInt64(current)}
	}
	return current, nil
}

// --- List operations ---

func (s *Store) LPush(key string, values ...string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if ok && e.IsExpired() {
		delete(sh.data, key)
		ok = false
	}
	if ok && e.Type != TypeList {
		return 0, ErrWrongType
	}
	if !ok {
		e = &Entry{Type: TypeList}
		sh.data[key] = e
	}
	for _, v := range values {
		e.List = append([]string{v}, e.List...)
	}
	return len(e.List), nil
}

func (s *Store) RPush(key string, values ...string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if ok && e.IsExpired() {
		delete(sh.data, key)
		ok = false
	}
	if ok && e.Type != TypeList {
		return 0, ErrWrongType
	}
	if !ok {
		e = &Entry{Type: TypeList}
		sh.data[key] = e
	}
	e.List = append(e.List, values...)
	return len(e.List), nil
}

func (s *Store) LPop(key string) (string, bool, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		return "", false, nil
	}
	if e.Type != TypeList {
		return "", false, ErrWrongType
	}
	if len(e.List) == 0 {
		return "", false, nil
	}
	val := e.List[0]
	e.List = e.List[1:]
	if len(e.List) == 0 {
		delete(sh.data, key)
	}
	return val, true, nil
}

func (s *Store) RPop(key string) (string, bool, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		return "", false, nil
	}
	if e.Type != TypeList {
		return "", false, ErrWrongType
	}
	if len(e.List) == 0 {
		return "", false, nil
	}
	val := e.List[len(e.List)-1]
	e.List = e.List[:len(e.List)-1]
	if len(e.List) == 0 {
		delete(sh.data, key)
	}
	return val, true, nil
}

func (s *Store) LRange(key string, start, stop int) ([]string, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return nil, nil
	}
	if e.Type != TypeList {
		return nil, ErrWrongType
	}
	length := len(e.List)
	if start < 0 {
		start = length + start
	}
	if stop < 0 {
		stop = length + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= length {
		stop = length - 1
	}
	if start > stop || start >= length {
		return nil, nil
	}
	result := make([]string, stop-start+1)
	copy(result, e.List[start:stop+1])
	return result, nil
}

func (s *Store) LLen(key string) (int, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return 0, nil
	}
	if e.Type != TypeList {
		return 0, ErrWrongType
	}
	return len(e.List), nil
}

// --- Set operations ---

func (s *Store) SAdd(key string, members ...string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if ok && e.IsExpired() {
		delete(sh.data, key)
		ok = false
	}
	if ok && e.Type != TypeSet {
		return 0, ErrWrongType
	}
	if !ok {
		e = &Entry{Type: TypeSet, Set: make(map[string]struct{})}
		sh.data[key] = e
	}
	added := 0
	for _, m := range members {
		if _, exists := e.Set[m]; !exists {
			e.Set[m] = struct{}{}
			added++
		}
	}
	return added, nil
}

func (s *Store) SRem(key string, members ...string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		return 0, nil
	}
	if e.Type != TypeSet {
		return 0, ErrWrongType
	}
	removed := 0
	for _, m := range members {
		if _, exists := e.Set[m]; exists {
			delete(e.Set, m)
			removed++
		}
	}
	if len(e.Set) == 0 {
		delete(sh.data, key)
	}
	return removed, nil
}

func (s *Store) SMembers(key string) ([]string, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return nil, nil
	}
	if e.Type != TypeSet {
		return nil, ErrWrongType
	}
	members := make([]string, 0, len(e.Set))
	for m := range e.Set {
		members = append(members, m)
	}
	return members, nil
}

func (s *Store) SIsMember(key, member string) (bool, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return false, nil
	}
	if e.Type != TypeSet {
		return false, ErrWrongType
	}
	_, exists := e.Set[member]
	return exists, nil
}

func (s *Store) SCard(key string) (int, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return 0, nil
	}
	if e.Type != TypeSet {
		return 0, ErrWrongType
	}
	return len(e.Set), nil
}

// --- Hash operations ---

func (s *Store) HSet(key string, fields map[string]string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if ok && e.IsExpired() {
		delete(sh.data, key)
		ok = false
	}
	if ok && e.Type != TypeHash {
		return 0, ErrWrongType
	}
	if !ok {
		e = &Entry{Type: TypeHash, Hash: make(map[string]string)}
		sh.data[key] = e
	}
	added := 0
	for k, v := range fields {
		if _, exists := e.Hash[k]; !exists {
			added++
		}
		e.Hash[k] = v
	}
	return added, nil
}

func (s *Store) HGet(key, field string) (string, bool, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return "", false, nil
	}
	if e.Type != TypeHash {
		return "", false, ErrWrongType
	}
	val, exists := e.Hash[field]
	return val, exists, nil
}

func (s *Store) HDel(key string, fields ...string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || e.IsExpired() {
		return 0, nil
	}
	if e.Type != TypeHash {
		return 0, ErrWrongType
	}
	deleted := 0
	for _, f := range fields {
		if _, exists := e.Hash[f]; exists {
			delete(e.Hash, f)
			deleted++
		}
	}
	if len(e.Hash) == 0 {
		delete(sh.data, key)
	}
	return deleted, nil
}

func (s *Store) HGetAll(key string) (map[string]string, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return nil, nil
	}
	if e.Type != TypeHash {
		return nil, ErrWrongType
	}
	result := make(map[string]string, len(e.Hash))
	for k, v := range e.Hash {
		result[k] = v
	}
	return result, nil
}

func (s *Store) HExists(key, field string) (bool, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return false, nil
	}
	if e.Type != TypeHash {
		return false, ErrWrongType
	}
	_, exists := e.Hash[field]
	return exists, nil
}

func (s *Store) HLen(key string) (int, error) {
	e, ok := s.GetEntry(key)
	if !ok {
		return 0, nil
	}
	if e.Type != TypeHash {
		return 0, ErrWrongType
	}
	return len(e.Hash), nil
}

// --- Rename ---

func (s *Store) Rename(oldKey, newKey string) error {
	oldSh := s.getShard(oldKey)
	oldSh.mu.Lock()
	e, ok := oldSh.data[oldKey]
	if !ok || e.IsExpired() {
		oldSh.mu.Unlock()
		return ErrNoSuchKey
	}
	delete(oldSh.data, oldKey)
	oldSh.mu.Unlock()

	newSh := s.getShard(newKey)
	newSh.mu.Lock()
	newSh.data[newKey] = e
	newSh.mu.Unlock()
	return nil
}

// --- Active expiry ---

func (s *Store) activeExpiry() {
	ticker := time.NewTicker(expiryTickRate)
	defer ticker.Stop()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	_ = rng
	for {
		select {
		case <-s.closeCh:
			return
		case <-ticker.C:
			for _, sh := range s.shards {
				s.expireShard(sh)
			}
		}
	}
}

func (s *Store) expireShard(sh *shard) {
	for {
		sh.mu.Lock()
		if len(sh.data) == 0 {
			sh.mu.Unlock()
			return
		}
		keys := make([]string, 0, expirySampleSize)
		i := 0
		for k := range sh.data {
			keys = append(keys, k)
			i++
			if i >= expirySampleSize {
				break
			}
		}
		expired := 0
		for _, k := range keys {
			if e, ok := sh.data[k]; ok && e.IsExpired() {
				delete(sh.data, k)
				expired++
			}
		}
		sh.mu.Unlock()
		if len(keys) == 0 || float64(expired)/float64(len(keys)) < expiryThreshold {
			return
		}
	}
}

// matchGlob matches a simple glob pattern against a string.
func matchGlob(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	return globMatch(pattern, s)
}

func globMatch(pattern, s string) bool {
	for len(pattern) > 0 {
		switch pattern[0] {
		case '*':
			for len(pattern) > 0 && pattern[0] == '*' {
				pattern = pattern[1:]
			}
			if len(pattern) == 0 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if globMatch(pattern, s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
			pattern = pattern[1:]
			s = s[1:]
		case '[':
			end := strings.IndexByte(pattern, ']')
			if end < 0 {
				return false
			}
			if len(s) == 0 {
				return false
			}
			class := pattern[1:end]
			matched := false
			negate := false
			if len(class) > 0 && class[0] == '^' {
				negate = true
				class = class[1:]
			}
			for _, c := range class {
				if byte(c) == s[0] {
					matched = true
				}
			}
			if negate {
				matched = !matched
			}
			if !matched {
				return false
			}
			pattern = pattern[end+1:]
			s = s[1:]
		default:
			if len(s) == 0 || pattern[0] != s[0] {
				return false
			}
			pattern = pattern[1:]
			s = s[1:]
		}
	}
	return len(s) == 0
}
