package task

import (
	"context"
	"sort"
	"strings"
	"unicode"
)

const checkEvery = 256

const topN = 5


func Analyze(ctx context.Context, text string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	res := Result{
		Characters: len([]rune(text)),
		Lines:      strings.Count(text, "\n") + 1,
	}

	freq := make(map[string]int)
	words := strings.FieldsFunc(text, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '\'' && r != '-'
	})
	for i, w := range words {
		if i%checkEvery == 0 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		w = strings.ToLower(strings.Trim(w, "'-"))
		if w == "" {
			continue
		}
		res.Words++
		freq[w]++
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	res.UniqueWords = len(freq)
	res.TopWords = topWords(freq, topN)
	return res, nil
}

func topWords(freq map[string]int, n int) []WordCount {
	list := make([]WordCount, 0, len(freq))
	for w, c := range freq {
		list = append(list, WordCount{Word: w, Count: c})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Count != list[j].Count {
			return list[i].Count > list[j].Count
		}
		return list[i].Word < list[j].Word 
	})
	if len(list) > n {
		list = list[:n]
	}
	return list
}
