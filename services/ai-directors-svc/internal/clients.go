package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// Keycloak: токены сервисных учёток директоров
// ---------------------------------------------------------------------------

// TokenSource issues Keycloak tokens for the directors' service accounts.
//
// This is the mechanism that makes "an agent sees no more than its
// director" true. Every Cube query carries a token of the director's own
// service account, so row-level security applies at the data layer.
// A prompt cannot talk its way past a token.
type TokenSource struct {
	baseURL      string
	realm        string
	clientID     string
	clientSecret string
	password     string
	http         *http.Client

	mu     sync.Mutex
	cached map[string]cachedToken
}

type cachedToken struct {
	token     string
	expiresAt time.Time
}

// KeycloakConfig describes how to obtain the service accounts' tokens.
type KeycloakConfig struct {
	BaseURL      string
	Realm        string
	ClientID     string
	ClientSecret string
	// Password is shared by the three service accounts in this local
	// environment and comes from KEYCLOAK_DEMO_PASSWORD. The accounts
	// themselves are separate users with separate realm roles — one shared
	// password does not merge their data visibility.
	Password string
}

// NewTokenSource builds the token source.
func NewTokenSource(cfg KeycloakConfig) *TokenSource {
	return &TokenSource{
		baseURL:      strings.TrimRight(cfg.BaseURL, "/"),
		realm:        cfg.Realm,
		clientID:     cfg.ClientID,
		clientSecret: cfg.ClientSecret,
		password:     cfg.Password,
		http:         &http.Client{Timeout: 10 * time.Second},
		cached:       make(map[string]cachedToken),
	}
}

type tokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
	Error       string `json:"error"`
	ErrorDesc   string `json:"error_description"`
}

// Token returns an access token for a director's service account.
func (s *TokenSource) Token(ctx context.Context, username string) (string, error) {
	s.mu.Lock()
	if cached, ok := s.cached[username]; ok && time.Now().Before(cached.expiresAt) {
		s.mu.Unlock()
		return cached.token, nil
	}
	s.mu.Unlock()

	endpoint := fmt.Sprintf("%s/realms/%s/protocol/openid-connect/token", s.baseURL, s.realm)
	form := url.Values{
		"grant_type":    {"password"},
		"client_id":     {s.clientID},
		"client_secret": {s.clientSecret},
		"username":      {username},
		"password":      {s.password},
		"scope":         {"openid profile"},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint,
		strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("keycloak: сформировать запрос токена: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := s.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("keycloak: запрос токена для %s: %w", username, err)
	}
	defer func() { _ = resp.Body.Close() }()

	var out tokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("keycloak: разбор ответа токена: %w", err)
	}
	if resp.StatusCode != http.StatusOK || out.AccessToken == "" {
		return "", fmt.Errorf(
			"keycloak: не удалось получить токен для сервисной учётки %s (%s): %s %s. "+
				"Проверьте, что учётка есть в realm bismar",
			username, resp.Status, out.Error, out.ErrorDesc)
	}

	// Обновляем на минуту раньше истечения: иначе токен может истечь
	// посередине агентного цикла, между двумя вызовами инструментов.
	ttl := time.Duration(out.ExpiresIn) * time.Second
	if ttl > time.Minute {
		ttl -= time.Minute
	}

	s.mu.Lock()
	s.cached[username] = cachedToken{token: out.AccessToken, expiresAt: time.Now().Add(ttl)}
	s.mu.Unlock()

	return out.AccessToken, nil
}

// ---------------------------------------------------------------------------
// Cube
// ---------------------------------------------------------------------------

// CubeClient queries the semantic layer.
type CubeClient struct {
	baseURL string
	tokens  *TokenSource
	http    *http.Client
	log     *slog.Logger
}

// NewCubeClient builds the client.
func NewCubeClient(baseURL string, tokens *TokenSource, log *slog.Logger) *CubeClient {
	return &CubeClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		tokens:  tokens,
		http:    &http.Client{Timeout: 30 * time.Second},
		log:     log,
	}
}

// MetricRow is one row of a Cube result.
type MetricRow struct {
	Dimension string `json:"dimension"`
	Value     string `json:"value"`
}

type cubeResponse struct {
	Data  []map[string]any `json:"data"`
	Error string           `json:"error"`
}

// Load runs a Cube query on behalf of a director.
func (c *CubeClient) Load(
	ctx context.Context,
	director Director,
	measure, dimension, dateRange string,
) ([]MetricRow, string, error) {
	token, err := c.tokens.Token(ctx, director.ServiceAccount)
	if err != nil {
		return nil, "", err
	}

	query := map[string]any{
		"measures": []string{measure},
		"limit":    50,
	}
	if dimension != "" {
		query["dimensions"] = []string{dimension}
	}
	if dateRange != "" {
		query["timeDimensions"] = []map[string]any{
			{
				"dimension": timeDimensionFor(measure),
				"dateRange": dateRange,
			},
		}
	}

	raw, err := json.Marshal(query)
	if err != nil {
		return nil, "", fmt.Errorf("cube: сериализация запроса: %w", err)
	}

	endpoint := fmt.Sprintf("%s/cubejs-api/v1/load?query=%s",
		c.baseURL, url.QueryEscape(string(raw)))

	var response cubeResponse
	if err := httpJSON(ctx, c.http, http.MethodGet, endpoint,
		map[string]string{"Authorization": token}, nil, &response); err != nil {
		return nil, string(raw), err
	}
	if response.Error != "" {
		return nil, string(raw), fmt.Errorf("cube: %s", response.Error)
	}

	rows := make([]MetricRow, 0, len(response.Data))
	for _, item := range response.Data {
		row := MetricRow{}
		if dimension != "" {
			row.Dimension = fmt.Sprintf("%v", item[dimension])
		}
		row.Value = formatMetricValue(item[measure])
		rows = append(rows, row)
	}

	return rows, string(raw), nil
}

// timeDimensionFor picks the time dimension matching a measure's cube.
//
// Cube rejects a query whose timeDimension belongs to another cube, and
// the error it returns is not obvious. Mapping it here keeps that detail
// out of the model's tool schema.
func timeDimensionFor(measure string) string {
	switch {
	case strings.HasPrefix(measure, "plan_execution."):
		return "plan_execution.period_month"
	case strings.HasPrefix(measure, "stock."):
		return "stock.updated_at"
	case strings.HasPrefix(measure, "sales_history."):
		return "sales_history.period_month"
	default:
		return "sales.order_date"
	}
}

// formatMetricValue renders a Cube value for the model.
//
// Numbers are rendered without exponent notation: 1.23e+07 in an answer
// to "what was the revenue" is technically correct and practically
// useless.
func formatMetricValue(value any) string {
	switch v := value.(type) {
	case nil:
		return "нет данных"
	case float64:
		if v == float64(int64(v)) {
			return fmt.Sprintf("%d", int64(v))
		}
		return fmt.Sprintf("%.2f", v)
	case string:
		return v
	default:
		return fmt.Sprintf("%v", v)
	}
}

// ---------------------------------------------------------------------------
// Qdrant
// ---------------------------------------------------------------------------

// QdrantClient searches the knowledge base.
type QdrantClient struct {
	baseURL    string
	collection string
	embeddings *EmbeddingClient
	http       *http.Client
	log        *slog.Logger
}

// NewQdrantClient builds the client.
func NewQdrantClient(
	baseURL, collection string,
	embeddings *EmbeddingClient,
	log *slog.Logger,
) *QdrantClient {
	return &QdrantClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		collection: collection,
		embeddings: embeddings,
		http:       &http.Client{Timeout: 30 * time.Second},
		log:        log,
	}
}

type qdrantSearchResponse struct {
	Result struct {
		Points []struct {
			Score   float64        `json:"score"`
			Payload map[string]any `json:"payload"`
		} `json:"points"`
	} `json:"result"`
	Status any `json:"status"`
}

// Search finds knowledge-base fragments by meaning.
func (q *QdrantClient) Search(ctx context.Context, query string, limit int) ([]KnowledgeRef, error) {
	// Префикс «query:» — требование моделей семейства e5. Индексатор
	// использует «passage:»; без согласованных префиксов качество поиска
	// заметно падает, потому что модель обучалась на асимметричной паре.
	vector, err := q.embeddings.Embed(ctx, "query: "+query)
	if err != nil {
		return nil, fmt.Errorf("эмбеддинг запроса: %w", err)
	}

	endpoint := fmt.Sprintf("%s/collections/%s/points/query", q.baseURL, q.collection)
	body := map[string]any{
		"query":        vector,
		"limit":        limit,
		"with_payload": true,
	}

	var response qdrantSearchResponse
	if err := httpJSON(ctx, q.http, http.MethodPost, endpoint, nil, body, &response); err != nil {
		return nil, err
	}

	hits := make([]KnowledgeRef, 0, len(response.Result.Points))
	for _, point := range response.Result.Points {
		document, _ := point.Payload["document"].(string)
		section, _ := point.Payload["section"].(string)
		text, _ := point.Payload["text"].(string)
		version, _ := point.Payload["version"].(string)

		// Версия документа идёт в ссылку: правило из отменённой версии
		// регламента хуже отсутствия правила.
		if version != "" {
			document = fmt.Sprintf("%s (версия %s)", document, version)
		}

		hits = append(hits, KnowledgeRef{
			Document: document,
			Section:  section,
			Excerpt:  truncate(strings.TrimSpace(text), 600),
			Score:    point.Score,
		})
	}
	return hits, nil
}

// Ping is used as a readiness check.
func (q *QdrantClient) Ping(ctx context.Context) error {
	endpoint := fmt.Sprintf("%s/collections/%s", q.baseURL, q.collection)
	if err := httpJSON(ctx, q.http, http.MethodGet, endpoint, nil, nil, nil); err != nil {
		return fmt.Errorf("qdrant: коллекция %s недоступна: %w. "+
			"Выполните make index-knowledge", q.collection, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Эмбеддинги через LLM-шлюз
// ---------------------------------------------------------------------------

// EmbeddingClient produces embeddings through the LLM gateway.
//
// Through the gateway, not directly: the gateway picks the backend, so
// indexing and search provably use the same model. Different models on
// the two sides give silently meaningless results — the vectors are not
// comparable, but search still returns something.
type EmbeddingClient struct {
	baseURL string
	apiKey  string
	model   string
	http    *http.Client
}

// NewEmbeddingClient builds the client.
func NewEmbeddingClient(baseURL, apiKey, model string) *EmbeddingClient {
	return &EmbeddingClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		model:   model,
		// Таймаут большой: первый запрос к заглушке грузит модель
		// эмбеддингов на CPU, это около 20 секунд.
		http: &http.Client{Timeout: 180 * time.Second},
	}
}

type embeddingResponse struct {
	Data []struct {
		Embedding []float64 `json:"embedding"`
		Index     int       `json:"index"`
	} `json:"data"`
}

// Embed returns the vector for one text.
func (e *EmbeddingClient) Embed(ctx context.Context, text string) ([]float64, error) {
	ctx, span := tracer.Start(ctx, "llm.embeddings")
	defer span.End()

	var response embeddingResponse
	if err := httpJSON(ctx, e.http, http.MethodPost, e.baseURL+"/v1/embeddings",
		map[string]string{"Authorization": "Bearer " + e.apiKey},
		map[string]any{"model": e.model, "input": text},
		&response); err != nil {
		return nil, err
	}
	if len(response.Data) == 0 {
		return nil, fmt.Errorf("шлюз вернул пустой список эмбеддингов")
	}
	return response.Data[0].Embedding, nil
}

// ---------------------------------------------------------------------------
// Прогноз спроса
// ---------------------------------------------------------------------------

// ForecastClient calls the demand forecast service.
type ForecastClient struct {
	baseURL string
	http    *http.Client
}

// NewForecastClient builds the client.
func NewForecastClient(baseURL string) *ForecastClient {
	return &ForecastClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: 30 * time.Second},
	}
}

// Forecast is the prediction returned by the ML service.
//
// Fields mirror ml/demand_forecast/serve.py exactly. Features and Note
// are carried through to the model rather than dropped: the features are
// what lets a person check why the number is what it is, and Note is how
// the service says "this horizon was scaled linearly from the trained
// one" — an agent that omits that caveat overstates the model.
type Forecast struct {
	SKU          string             `json:"sku"`
	HorizonDays  int                `json:"horizon_days"`
	ForecastQty  float64            `json:"forecast_qty"`
	DailyQty     float64            `json:"daily_qty"`
	ModelName    string             `json:"model_name"`
	ModelVersion string             `json:"model_version"`
	Features     map[string]float64 `json:"features,omitempty"`
	Note         string             `json:"note,omitempty"`
}

// Predict asks for a demand forecast.
func (f *ForecastClient) Predict(ctx context.Context, sku string, horizonDays int) (Forecast, error) {
	ctx, span := tracer.Start(ctx, "ml.forecast_demand")
	defer span.End()

	var forecast Forecast
	err := httpJSON(ctx, f.http, http.MethodPost, f.baseURL+"/predict", nil,
		map[string]any{"sku": sku, "horizon_days": horizonDays}, &forecast)
	if err != nil {
		return Forecast{}, err
	}
	return forecast, nil
}

// Ping is used as a readiness check.
func (f *ForecastClient) Ping(ctx context.Context) error {
	return httpJSON(ctx, f.http, http.MethodGet, f.baseURL+"/health", nil, nil, nil)
}
