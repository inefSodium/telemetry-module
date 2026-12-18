package main

import (
	"fmt"
	"os"

	"golang.org/x/crypto/bcrypt"
)

// Утилита для генерации bcrypt-хэша пароля администратора (ТЗ п. 4.6.3).
// Использование: go run ./cmd/hash-password "ваш_пароль"
func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "Использование: %s <пароль>\n", os.Args[0])
		os.Exit(1)
	}

	password := os.Args[1]
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка хэширования: %v\n", err)
		os.Exit(1)
	}

	fmt.Println(string(hash))
}
