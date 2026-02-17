package otp

import (
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand"
)

const (
	otpChars = "0123456789"
	min      = 100000
	max      = 999999
)

var (
	logger = slog.Default()
)

func GenerateOTP(length int) string {
	buf := make([]byte, length)
	_, err := io.ReadAtLeast(rand.Reader, buf, length)
	if err != nil {
		logger.Error("Failed to generate OTP. Using fallback method", "requested length", length, "err", err)
		return generateOTPFallback(length)
	}
	for i := range length {
		// use the rand digits to pick from the available otp chars
		buf[i] = otpChars[int(buf[i])%len(otpChars)]
	}

	return string(buf)
}

func generateOTPFallback(lenght int) string {
	code := mrand.Intn(max-min-1) + min
	return fmt.Sprintf("%0*d", lenght, code) // format code as a digit of lenght with leading 0s
}
