package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"
)

// Token - структура сообщения
type Token struct {
	Data string
	RecipientHash string
	TTL int
}

func main() {
	rand.Seed(time.Now().UnixNano())

	// 1. Чтение аргументов
	if len(os.Args) < 2 {
		fmt.Println("Ошибка: укажите число узлов.")
		fmt.Println("Пример: go run main.go 5")
		return
	}

	n, err := strconv.Atoi(os.Args[1])
	if err != nil || n < 2 {
		fmt.Println("Число узлов должно быть целым числом >= 2")
		return
	}

	fmt.Printf("Запуск TokenRing на %d узлах\n", n)

	// 2. Создание каналов
	chans := make([]chan Token, n)
	for i := 0; i < n; i++ {
		chans[i] = make(chan Token, 5)
	}

	var wg sync.WaitGroup
	wg.Add(n)

	// 3. Запуск узлов
	for i := 0; i < n; i++ {
		// Узел i читает из chans[i] и пишет в chans[i+1]
		go nodeWorker(i, n, chans[i], chans[(i+1)%n], &wg)
	}

	// 4. Отправка первого сообщения (Main -> Node 1)
	targetID := rand.Intn(n) // Случайный получатель
	// Исключаем отправку узлом 1 самому себе сразу же, чтобы было видно движение
	if targetID == 1 {
		targetID = 0
	}

	msg := Token{
		Data: "START MESSAGE",
		RecipientHash: makeHash(targetID),
		TTL: n * 2,
	}

	fmt.Printf("[Main] Отправляет сообщение в Node 1 для Node %d\n", targetID)
	chans[1] <- msg

	wg.Wait()
}

func nodeWorker(id, totalNodes int, in <-chan Token, out chan<- Token, wg *sync.WaitGroup) {
	defer wg.Done()
	myHash := makeHash(id)

	for t := range in {
		// Небольшая пауза для читаемости вывода
		time.Sleep(200 * time.Millisecond)

		if t.RecipientHash == myHash {
			// Сообщение дошло
			fmt.Printf("[Node %d] ПРИНЯЛ: %s\n", id, t.Data)

			// Генерация нового сообщения
			newDest := rand.Intn(totalNodes)
			for newDest == id {
				newDest = rand.Intn(totalNodes)
			}

			newMsg := Token{
				Data: fmt.Sprintf("Msg from %d", id),
				RecipientHash: makeHash(newDest),
				TTL: totalNodes + 2,
			}

			fmt.Printf("[Node %d] Генерирует новое для Node %d\n", id, newDest)
			out <- newMsg
		} else {
			// Пересылка дальше
			t.TTL--
			if t.TTL > 0 {
				fmt.Printf("[Node %d] Пересылает (TTL=%d)\n", id, t.TTL)
				out <- t
			} else {
				fmt.Printf("[Node %d] TTL истек, пакет удален\n", id)
			}
		}
	}
}

// makeHash создает SHA256 хэш от ID узла
func makeHash(id int) string {
	h := sha256.Sum256([]byte(strconv.Itoa(id)))
	return hex.EncodeToString(h[:])
}