package channels

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"push-service/models"
	"github.com/go-resty/resty/v2"
)

type SMSSender struct {
	client *resty.Client
}

func NewSMSSender() *SMSSender {
	client := resty.New().
		SetTimeout(10 * time.Second).
		SetRetryCount(2).
		SetRetryWaitTime(1 * time.Second).
		SetRetryMaxWaitTime(5 * time.Second)
	return &SMSSender{client: client}
}

func (s *SMSSender) Type() models.ChannelType {
	return models.ChannelTypeSMS
}

func (s *SMSSender) Send(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	if channel.SMSConfig == nil {
		return fmt.Errorf("sms config is nil")
	}
	if recipient.Phone == "" {
		return fmt.Errorf("recipient phone is empty")
	}

	cfg := channel.SMSConfig

	switch cfg.Provider {
	case "aliyun":
		return s.sendAliyun(channel, recipient, content)
	case "tencent":
		return s.sendTencent(channel, recipient, content)
	default:
		return fmt.Errorf("unsupported SMS provider: %s", cfg.Provider)
	}
}

func (s *SMSSender) sendAliyun(channel *models.Channel, recipient *models.Recipient, content string) error {
	cfg := channel.SMSConfig

	params := map[string]string{
		"Action":      "SendSms",
		"Version":     "2017-05-25",
		"RegionId":    cfg.Region,
		"PhoneNumbers": recipient.Phone,
		"SignName":    cfg.SignName,
		"TemplateCode": cfg.TemplateCode,
		"TemplateParam": content,
		"Format":      "JSON",
		"SignatureMethod": "HMAC-SHA256",
		"SignatureVersion": "1.0",
		"SignatureNonce": fmt.Sprintf("%d", time.Now().UnixNano()),
		"Timestamp":   time.Now().UTC().Format("2006-01-02T15:04:05Z"),
		"AccessKeyId": cfg.AccessKey,
	}

	signature := signAliyun(cfg.AccessKey, cfg.SecretKey, params)
	params["Signature"] = signature

	urlStr := fmt.Sprintf("https://dysmsapi.aliyuncs.com/")
	resp, err := s.client.R().
		SetQueryParams(params).
		Get(urlStr)

	if err != nil {
		return fmt.Errorf("aliyun sms error: %w", err)
	}

	if resp.StatusCode() >= 400 {
		return fmt.Errorf("aliyun sms error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}

func signAliyun(accessKey, secretKey string, params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var query strings.Builder
	for i, k := range keys {
		if i > 0 {
			query.WriteString("&")
		}
		query.WriteString(percentEncode(k))
		query.WriteString("=")
		query.WriteString(percentEncode(params[k]))
	}

	stringToSign := "GET&%2F&" + percentEncode(query.String())

	h := hmac.New(sha256.New, []byte(secretKey+"&"))
	h.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func percentEncode(s string) string {
	return url.QueryEscape(s)
}

func (s *SMSSender) sendTencent(channel *models.Channel, recipient *models.Recipient, content string) error {
	cfg := channel.SMSConfig

	service := "sms"
	host := "sms.tencentcloudapi.com"
	algorithm := "TC3-HMAC-SHA256"
	timestamp := time.Now().Unix()
	date := time.Now().UTC().Format("2006-01-02")

	payload := fmt.Sprintf(`{"PhoneNumberSet":["%s"],"SmsSdkAppId":"%s","SignName":"%s","TemplateId":"%s","TemplateParamSet":[%s]}`,
		recipient.Phone, cfg.AccessKey, cfg.SignName, cfg.TemplateCode, content)

	canonicalRequest := "POST\n/\n\ncontent-type:application/json\nhost:" + host + "\n\ncontent-type;host\n" + sha256Hex(payload)

	credentialScope := date + "/" + service + "/tc3_request"
	stringToSign := algorithm + "\n" + fmt.Sprintf("%d", timestamp) + "\n" + credentialScope + "\n" + sha256Hex(canonicalRequest)

	secretDate := hmacSHA256([]byte("TC3"+cfg.SecretKey), date)
	secretService := hmacSHA256(secretDate, service)
	secretSigning := hmacSHA256(secretService, "tc3_request")
	signature := hex.EncodeToString(hmacSHA256(secretSigning, stringToSign))

	authHeader := algorithm + " Credential=" + cfg.AccessKey + "/" + credentialScope +
		", SignedHeaders=content-type;host, Signature=" + signature

	resp, err := s.client.R().
		SetHeader("Content-Type", "application/json").
		SetHeader("Host", host).
		SetHeader("X-TC-Timestamp", fmt.Sprintf("%d", timestamp)).
		SetHeader("X-TC-Version", "2021-01-11").
		SetHeader("X-TC-Action", "SendSms").
		SetHeader("Authorization", authHeader).
		SetBody(payload).
		Post("https://" + host + "/")

	if err != nil {
		return fmt.Errorf("tencent sms error: %w", err)
	}

	if resp.StatusCode() >= 400 {
		return fmt.Errorf("tencent sms error: status=%d body=%s", resp.StatusCode(), resp.String())
	}
	return nil
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func sha256Hex(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
