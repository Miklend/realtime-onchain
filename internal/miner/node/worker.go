// интерфейсы для связки получения и сохранения блоков
package node

import "context"

type Worker interface {
	TransferBlocks(ctx context.Context, in <-chan *Block)
}
