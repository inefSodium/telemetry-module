package main

import (
	"fmt"
	"os"

	"golang.org/x/crypto/bcrypt"
)

// Утилита принимает пароль аргументом и печатает bcrypt-хеш для AUTH_PASSWORD_HASH.
func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "Использование: %s <пароль>\n", os.Args[0])
		os.Exit(1)
	}

	password := os.Args[1]
	// Сгенерированный хеш загружается из настроек, а при входе сервер проверяет по нему пароль.
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка хэширования: %v\n", err)
		os.Exit(1)
	}

	fmt.Println(string(hash))
}
