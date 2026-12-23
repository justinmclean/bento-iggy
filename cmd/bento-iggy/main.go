// SPDX-License-Identifier: Apache-2.0

// Command bento-iggy is Bento with the Apache Iggy input and output.
package main

import (
	"context"

	_ "github.com/warpstreamlabs/bento/public/components/io"
	_ "github.com/warpstreamlabs/bento/public/components/kafka"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"

	_ "github.com/justinmclean/bento-iggy/iggy"
)

func main() {
	service.RunCLI(context.Background())
}
