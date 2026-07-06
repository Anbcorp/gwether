package util

import (
	"strings"
)

type ArrayFlags []string

func (i *ArrayFlags) String() string {
	return ""
}

func (i *ArrayFlags) Set(value string) error {
	*i = append(*i, strings.TrimSpace(value))
	return nil
}

/*func main() {
	var myFlags ArrayFlags

	flag.Var(&myFlags, "term", "my terms")
	flag.Parse()
	log.Printf("%v", myFlags)
}*/
