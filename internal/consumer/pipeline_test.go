package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/kirillkrasnov2109/TestWBProject/internal/classify"
	"github.com/kirillkrasnov2109/TestWBProject/internal/model"
)

// _-------------------
// Тестовые заглушки
// _-------------------

type mockRawWriter struct {
	mu   sync.Mutex
	docs map[string]model.SearchEventRaw
	err  error
}

func newMockRaw() *mockRawWriter {
	return &mockRawWriter{docs: make(map[string]model.SearchEventRaw)}
}

func (m *mockRawWriter) InsertRaw(_ context.Context, e model.SearchEventRaw) error {
	if m.err != nil {
		return m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.docs[e.EventID] = e
	return nil
}

func (m *mockRawWriter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.docs)
}

type mockClassifiedWriter struct {
	mu   sync.Mutex
	docs []model.SearchEventClassified
	err  error
}

func (m *mockClassifiedWriter) InsertClassified(_ context.Context, e model.SearchEventClassified) error {
	if m.err != nil {
		return m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.docs = append(m.docs, e)
	return nil
}

func (m *mockClassifiedWriter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.docs)
}

type mockRecorder struct {
	mu     sync.Mutex
	events []model.SearchEventClassified
	err    error
}

func (m *mockRecorder) AddEvent(_ context.Context, e model.SearchEventClassified) error {
	if m.err != nil {
		return m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, e)
	return nil
}

func (m *mockRecorder) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.events)
}

func (m *mockRecorder) first() (model.SearchEventClassified, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.events) == 0 {
		return model.SearchEventClassified{}, false
	}
	return m.events[0], true
}

// _-------------------
// Вспомогательные функции
// _-------------------

func newTestPipeline(raw RawWriter, cls ClassifiedWriter, rec EventRecorder) *Pipeline {
	return NewPipeline(PipelineConfig{
		Classifier: classify.New(),
		RawLogs:    raw,
		ClassLogs:  cls,
		Recorder:   rec,
		Logger:     zap.NewNop(),
	})
}

func kafkaMsg(t *testing.T, e model.SearchEventRaw) kafka.Message {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return kafka.Message{Value: b, Time: e.OccurredAt}
}

func validEvent(id, query, userHash string) model.SearchEventRaw {
	return model.SearchEventRaw{
		EventID:    id,
		Query:      query,
		UserIDHash: userHash,
		OccurredAt: time.Now(),
	}
}

// _-------------------
// Тесты Pipeline.Process
// _-------------------

func TestPipeline_ValidEvent_HappyPath(t *testing.T) {
	raw := newMockRaw()
	cls := &mockClassifiedWriter{}
	rec := &mockRecorder{}
	p := newTestPipeline(raw, cls, rec)

	err := p.Process(context.Background(), kafkaMsg(t, validEvent("e1", "iphone 15", "user-abc")))
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if got := raw.count(); got != 1 {
		t.Errorf("raw writes = %d, want 1", got)
	}
	if got := cls.count(); got != 1 {
		t.Errorf("classified writes = %d, want 1", got)
	}
	if got := rec.count(); got != 1 {
		t.Errorf("aggregator events = %d, want 1", got)
	}
}

func TestPipeline_InvalidJSON_ReturnsSkipMessage(t *testing.T) {
	p := newTestPipeline(newMockRaw(), &mockClassifiedWriter{}, &mockRecorder{})
	err := p.Process(context.Background(), kafka.Message{Value: []byte("not valid json")})
	if !errors.Is(err, ErrSkipMessage) {
		t.Errorf("want ErrSkipMessage, got %v", err)
	}
}

func TestPipeline_MissingEventID_ReturnsSkipMessage(t *testing.T) {
	p := newTestPipeline(newMockRaw(), &mockClassifiedWriter{}, &mockRecorder{})
	// event_id пустой — не проходит валидацию
	e := model.SearchEventRaw{Query: "iphone", UserIDHash: "u1", OccurredAt: time.Now()}
	err := p.Process(context.Background(), kafkaMsg(t, e))
	if !errors.Is(err, ErrSkipMessage) {
		t.Errorf("missing event_id: want ErrSkipMessage, got %v", err)
	}
}

func TestPipeline_MissingActor_ReturnsSkipMessage(t *testing.T) {
	p := newTestPipeline(newMockRaw(), &mockClassifiedWriter{}, &mockRecorder{})
	// Все поля актора отсутствуют — событие невалидно
	e := model.SearchEventRaw{EventID: "e2", Query: "iphone", OccurredAt: time.Now()}
	err := p.Process(context.Background(), kafkaMsg(t, e))
	if !errors.Is(err, ErrSkipMessage) {
		t.Errorf("missing actor: want ErrSkipMessage, got %v", err)
	}
}

func TestPipeline_WhitespaceOnlyQuery_FailsValidation(t *testing.T) {
	raw := newMockRaw()
	p := newTestPipeline(raw, &mockClassifiedWriter{}, &mockRecorder{})

	// Пробельный запрос → не проходит Validate() (TrimSpace == "") → ErrSkipMessage
	// Важно: raw не пишется, потому что вставка происходит ПОСЛЕ валидации.
	e := model.SearchEventRaw{EventID: "e3a", Query: "   ", UserIDHash: "u1", OccurredAt: time.Now()}
	err := p.Process(context.Background(), kafkaMsg(t, e))

	if !errors.Is(err, ErrSkipMessage) {
		t.Errorf("whitespace query: want ErrSkipMessage, got %v", err)
	}
	if got := raw.count(); got != 0 {
		t.Errorf("raw writes = %d, want 0 (validation rejects before raw insert)", got)
	}
}

func TestPipeline_UnprintableQuery_ClassifierReturnsNil(t *testing.T) {
	raw := newMockRaw()
	cls := &mockClassifiedWriter{}
	rec := &mockRecorder{}
	p := newTestPipeline(raw, cls, rec)

	// "\x00" проходит Validate() (TrimSpace("\x00") != ""), но normalize.Query удаляет
	// управляющие символы → пустая строка → классификатор вернёт nil.
	e := model.SearchEventRaw{EventID: "e3b", Query: "\x00", UserIDHash: "u1", OccurredAt: time.Now()}
	err := p.Process(context.Background(), kafkaMsg(t, e))

	if !errors.Is(err, ErrSkipMessage) {
		t.Errorf("unprintable query: want ErrSkipMessage, got %v", err)
	}
	// Raw записывается ДО классификации — должна быть одна запись
	if got := raw.count(); got != 1 {
		t.Errorf("raw writes = %d, want 1 (stored before classifier returned nil)", got)
	}
	// Classified и агрегатор не должны получить ничего
	if got := cls.count(); got != 0 {
		t.Errorf("classified writes = %d, want 0", got)
	}
	if got := rec.count(); got != 0 {
		t.Errorf("aggregator events = %d, want 0", got)
	}
}

func TestPipeline_RawInsertFails_TransientError(t *testing.T) {
	sentinel := errors.New("mongo down")
	raw := newMockRaw()
	raw.err = sentinel
	cls := &mockClassifiedWriter{}
	rec := &mockRecorder{}
	p := newTestPipeline(raw, cls, rec)

	err := p.Process(context.Background(), kafkaMsg(t, validEvent("e4", "iphone", "u1")))

	// Транзиентная ошибка — не ErrSkipMessage, offset не коммитится
	if errors.Is(err, ErrSkipMessage) {
		t.Error("raw insert failure must NOT be ErrSkipMessage")
	}
	if err == nil {
		t.Error("raw insert failure must return non-nil error")
	}
	// Классификация и запись classified не должны происходить
	if got := cls.count(); got != 0 {
		t.Errorf("classified writes = %d, want 0 after raw failure", got)
	}
	if got := rec.count(); got != 0 {
		t.Errorf("aggregator events = %d, want 0 after raw failure", got)
	}
}

func TestPipeline_ClassifiedInsertFails_TransientError(t *testing.T) {
	sentinel := errors.New("mongo down")
	raw := newMockRaw()
	cls := &mockClassifiedWriter{err: sentinel}
	rec := &mockRecorder{}
	p := newTestPipeline(raw, cls, rec)

	err := p.Process(context.Background(), kafkaMsg(t, validEvent("e5", "iphone", "u1")))

	if errors.Is(err, ErrSkipMessage) {
		t.Error("classified insert failure must NOT be ErrSkipMessage")
	}
	if err == nil {
		t.Error("classified insert failure must return non-nil error")
	}
	// Сырое событие записано до сбоя
	if got := raw.count(); got != 1 {
		t.Errorf("raw writes = %d, want 1", got)
	}
	// После сбоя classified агрегатор не должен получить событие
	if got := rec.count(); got != 0 {
		t.Errorf("aggregator events = %d, want 0 after classified failure", got)
	}
}

func TestPipeline_AggregatorFails_TransientError(t *testing.T) {
	sentinel := errors.New("aggregator full")
	rec := &mockRecorder{err: sentinel}
	p := newTestPipeline(newMockRaw(), &mockClassifiedWriter{}, rec)

	err := p.Process(context.Background(), kafkaMsg(t, validEvent("e6", "iphone", "u1")))

	if errors.Is(err, ErrSkipMessage) {
		t.Error("aggregator failure must NOT be ErrSkipMessage")
	}
	if err == nil {
		t.Error("aggregator failure must return non-nil error")
	}
}

func TestPipeline_QueryNormalized_ExactKeyLowercase(t *testing.T) {
	cls := &mockClassifiedWriter{}
	p := newTestPipeline(newMockRaw(), cls, &mockRecorder{})

	// Запрос в смешанном регистре с лишними пробелами
	e := validEvent("e7", "  iPhone 15 PRO  ", "u1")
	if err := p.Process(context.Background(), kafkaMsg(t, e)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	cls.mu.Lock()
	key := cls.docs[0].ExactKey
	cls.mu.Unlock()

	if key != "iphone 15 pro" {
		t.Errorf("ExactKey = %q, want %q", key, "iphone 15 pro")
	}
}

func TestPipeline_OccurredAt_FallsBackToBrokerTime(t *testing.T) {
	cls := &mockClassifiedWriter{}
	p := newTestPipeline(newMockRaw(), cls, &mockRecorder{})

	// OccurredAt нулевой → должно использоваться время брокера
	e := model.SearchEventRaw{EventID: "e8", Query: "iphone", UserIDHash: "u1"}
	brokerTime := time.Now().Add(-5 * time.Second)
	b, _ := json.Marshal(e)
	msg := kafka.Message{Value: b, Time: brokerTime}

	if err := p.Process(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Событие должно пройти (OccurredAt заполнен временем брокера, validation проходит)
	if got := cls.count(); got != 1 {
		t.Errorf("classified writes = %d, want 1", got)
	}
}

func TestPipeline_ActorKey_PriorityChain(t *testing.T) {
	rec := &mockRecorder{}
	p := newTestPipeline(newMockRaw(), &mockClassifiedWriter{}, rec)

	// Только ip_hash — приоритет наименьший, но должен пройти
	e := model.SearchEventRaw{EventID: "e9", Query: "iphone", IPHash: "ip-hash-1", OccurredAt: time.Now()}
	if err := p.Process(context.Background(), kafkaMsg(t, e)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got, ok := rec.first()
	if !ok {
		t.Fatal("no events in aggregator")
	}
	if got.ActorKey != "i:ip-hash-1" {
		t.Errorf("ActorKey = %q, want %q", got.ActorKey, "i:ip-hash-1")
	}
}

func TestPipeline_ClassifierVersion_Propagated(t *testing.T) {
	cls := &mockClassifiedWriter{}
	p := newTestPipeline(newMockRaw(), cls, &mockRecorder{})

	if err := p.Process(context.Background(), kafkaMsg(t, validEvent("e10", "iphone", "u1"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	cls.mu.Lock()
	version := cls.docs[0].ClassifierVersion
	cls.mu.Unlock()

	if version == "" {
		t.Error("ClassifierVersion must be propagated into classified event")
	}
	if version != classify.Version {
		t.Errorf("ClassifierVersion = %q, want %q", version, classify.Version)
	}
}

func TestPipeline_MultipleEvents_AllProcessed(t *testing.T) {
	raw := newMockRaw()
	cls := &mockClassifiedWriter{}
	rec := &mockRecorder{}
	p := newTestPipeline(raw, cls, rec)

	events := []model.SearchEventRaw{
		validEvent("ev-1", "кроссовки найк", "u1"),
		validEvent("ev-2", "iphone 15 pro", "u2"),
		validEvent("ev-3", "samsung galaxy", "u3"),
	}

	for _, e := range events {
		if err := p.Process(context.Background(), kafkaMsg(t, e)); err != nil {
			t.Fatalf("event %s: unexpected error: %v", e.EventID, err)
		}
	}

	if got := raw.count(); got != 3 {
		t.Errorf("raw writes = %d, want 3", got)
	}
	if got := cls.count(); got != 3 {
		t.Errorf("classified writes = %d, want 3", got)
	}
	if got := rec.count(); got != 3 {
		t.Errorf("aggregator events = %d, want 3", got)
	}
}
