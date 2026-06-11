package channels

import (
	"crypto/tls"
	"fmt"
	"net/smtp"
	"strings"

	"push-service/models"
)

type EmailSender struct{}

func NewEmailSender() *EmailSender {
	return &EmailSender{}
}

func (s *EmailSender) Type() models.ChannelType {
	return models.ChannelTypeEmail
}

func (s *EmailSender) Send(channel *models.Channel, recipient *models.Recipient, subject, content string) error {
	if channel.EmailConfig == nil {
		return fmt.Errorf("email config is nil")
	}
	if recipient.Email == "" {
		return fmt.Errorf("recipient email is empty")
	}

	cfg := channel.EmailConfig
	to := recipient.Email

	msg := buildEmailMessage(cfg.From, to, subject, content)

	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	auth := smtp.PlainAuth("", cfg.User, cfg.Pass, cfg.Host)

	if cfg.Port == 465 {
		return sendTLS(addr, cfg.Host, auth, cfg.From, []string{to}, msg)
	}

	return smtp.SendMail(addr, auth, cfg.From, []string{to}, msg)
}

func sendTLS(addr, host string, auth smtp.Auth, from string, to []string, msg []byte) error {
	tlsConfig := &tls.Config{ServerName: host}

	conn, err := tls.Dial("tcp", addr, tlsConfig)
	if err != nil {
		return fmt.Errorf("tls dial error: %w", err)
	}
	defer conn.Close()

	c, err := smtp.NewClient(conn, host)
	if err != nil {
		return fmt.Errorf("smtp client error: %w", err)
	}
	defer c.Quit()

	if auth != nil {
		if err := c.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth error: %w", err)
		}
	}

	if err := c.Mail(from); err != nil {
		return fmt.Errorf("smtp mail error: %w", err)
	}

	for _, addr := range to {
		if err := c.Rcpt(addr); err != nil {
			return fmt.Errorf("smtp rcpt error: %w", err)
		}
	}

	w, err := c.Data()
	if err != nil {
		return fmt.Errorf("smtp data error: %w", err)
	}

	if _, err := w.Write(msg); err != nil {
		return fmt.Errorf("smtp write error: %w", err)
	}

	if err := w.Close(); err != nil {
		return fmt.Errorf("smtp close error: %w", err)
	}

	return nil
}

func buildEmailMessage(from, to, subject, body string) []byte {
	var builder strings.Builder

	builder.WriteString(fmt.Sprintf("From: %s\r\n", from))
	builder.WriteString(fmt.Sprintf("To: %s\r\n", to))
	builder.WriteString(fmt.Sprintf("Subject: %s\r\n", subject))
	builder.WriteString("MIME-Version: 1.0\r\n")
	builder.WriteString("Content-Type: multipart/alternative; boundary=\"boundary-001\"\r\n")
	builder.WriteString("\r\n")

	builder.WriteString("--boundary-001\r\n")
	builder.WriteString("Content-Type: text/plain; charset=UTF-8\r\n")
	builder.WriteString("Content-Transfer-Encoding: quoted-printable\r\n")
	builder.WriteString("\r\n")
	builder.WriteString(stripHTML(body))
	builder.WriteString("\r\n")

	builder.WriteString("--boundary-001\r\n")
	builder.WriteString("Content-Type: text/html; charset=UTF-8\r\n")
	builder.WriteString("Content-Transfer-Encoding: quoted-printable\r\n")
	builder.WriteString("\r\n")
	builder.WriteString(body)
	builder.WriteString("\r\n")
	builder.WriteString("--boundary-001--\r\n")

	return []byte(builder.String())
}

func stripHTML(html string) string {
	var result strings.Builder
	inTag := false
	for i := 0; i < len(html); i++ {
		if html[i] == '<' {
			inTag = true
			continue
		}
		if html[i] == '>' {
			inTag = false
			continue
		}
		if !inTag {
			result.WriteByte(html[i])
		}
	}
	return result.String()
}
