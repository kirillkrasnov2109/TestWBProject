package model

import (
	"strings"
	"time"
)

// _-------------------
// SearchEventRaw
// _-------------------

// SearchEventRaw — контракт Kafka-сообщения для топика search.events.raw.
// Кодировка: JSON UTF-8, одно событие на сообщение.
type SearchEventRaw struct {
	// EventID — UUID v4, служит _id в MongoDB для идемпотентного хранения.
	EventID string `json:"event_id" bson:"_id"`

	// OccurredAt — авторитетное время события из сервиса поиска (не время попадания в Kafka).
	// Нужно для точного скользящего окна при лаге консьюмера.
	OccurredAt time.Time `json:"occurred_at" bson:"occurred_at"`

	Query string `json:"query" bson:"query"`

	// Идентификаторы актора: хотя бы один обязателен, все значения хешированы SHA-256.
	UserIDHash    string `json:"user_id_hash,omitempty" bson:"user_id_hash,omitempty"`
	SessionID     string `json:"session_id,omitempty" bson:"session_id,omitempty"`
	DeviceIDHash  string `json:"device_id_hash,omitempty" bson:"device_id_hash,omitempty"`
	IPHash        string `json:"ip_hash,omitempty" bson:"ip_hash,omitempty"`
	UserAgentHash string `json:"user_agent_hash,omitempty" bson:"user_agent_hash,omitempty"`

	Source string `json:"source,omitempty" bson:"source,omitempty"`
	Region string `json:"region,omitempty" bson:"region,omitempty"`
	Locale string `json:"locale,omitempty" bson:"locale,omitempty"`
}

// Validate проверяет обязательные поля события.
func (e SearchEventRaw) Validate() error {
	var errs ValidationErrors

	if strings.TrimSpace(e.EventID) == "" {
		errs = append(errs, ValidationError{Field: "event_id", Message: "required"})
	}
	if e.OccurredAt.IsZero() {
		errs = append(errs, ValidationError{Field: "occurred_at", Message: "required"})
	}
	if strings.TrimSpace(e.Query) == "" {
		errs = append(errs, ValidationError{
			Field:   "query",
			Message: "required and must not be empty after trim",
		})
	}
	if e.UserIDHash == "" && e.SessionID == "" && e.DeviceIDHash == "" && e.IPHash == "" {
		errs = append(errs, ValidationError{
			Field:   "actor",
			Message: "at least one of user_id_hash, session_id, device_id_hash, ip_hash is required",
		})
	}

	if len(errs) > 0 {
		return errs
	}
	return nil
}

// ActorKey возвращает идентификатор актора с наивысшим приоритетом.
// Приоритет: user_id_hash > device_id_hash > session_id > ip_hash.
// Префикс-буква исключает коллизии между типами идентификаторов.
func (e SearchEventRaw) ActorKey() string {
	switch {
	case e.UserIDHash != "":
		return "u:" + e.UserIDHash
	case e.DeviceIDHash != "":
		return "d:" + e.DeviceIDHash
	case e.SessionID != "":
		return "s:" + e.SessionID
	case e.IPHash != "":
		return "i:" + e.IPHash
	default:
		return ""
	}
}

// _-------------------
// SearchEventClassified
// _-------------------

// SearchEventClassified — результат классификации сырого события.
// Записывается в classified_search_logs и передаётся в агрегатор.
type SearchEventClassified struct {
	EventID         string    `json:"event_id" bson:"_id"`
	OccurredAt      time.Time `json:"occurred_at" bson:"occurred_at"`
	ReceivedAt      time.Time `json:"received_at" bson:"received_at"`
	RawQuery        string    `json:"raw_query" bson:"raw_query"`
	NormalizedQuery string    `json:"normalized_query" bson:"normalized_query"`
	// ExactKey — канонический ключ для счётчика в скользящем окне и exact-матчинга стоп-листа.
	ExactKey          string    `json:"exact_key" bson:"exact_key"`
	LemmaKey          string    `json:"lemma_key" bson:"lemma_key"`
	Lemmas            []string  `json:"lemmas" bson:"lemmas"`
	Category          string    `json:"category" bson:"category"`
	ClassifierVersion string    `json:"classifier_version" bson:"classifier_version"`
	ActorKey          string    `json:"actor_key" bson:"actor_key"`
	Source            string    `json:"source,omitempty" bson:"source,omitempty"`
	Region            string    `json:"region,omitempty" bson:"region,omitempty"`
	Locale            string    `json:"locale,omitempty" bson:"locale,omitempty"`
	ClassifiedAt      time.Time `json:"classified_at" bson:"classified_at"`
}
