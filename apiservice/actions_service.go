package apiservice

import (
	"context"
	"database/sql"
	"time"

	"github.com/iotexproject/iotex-address/address"
	"github.com/iotexproject/iotex-analyser-api/api"
	"github.com/iotexproject/iotex-analyser-api/common"
	"github.com/iotexproject/iotex-analyser-api/db"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type XrcType int

const (
	Xrc20 XrcType = iota
	Xrc721
)

type ActionsService struct {
	api.UnimplementedActionsServiceServer
}

func (s *ActionsService) GetEvmTransferDetailListByAddress(ctx context.Context, req *api.ActionsRequest) (*api.EvmTransferDetailListByAddressResponse, error) {
	resp := &api.EvmTransferDetailListByAddressResponse{
		Count: 0,
	}
	db := db.DB()
	addr, err := common.NormalizeAddress("address", req.GetAddress())
	if err != nil {
		return nil, err
	}
	offset := common.PageOffsetOf(req.GetOffset())
	size := common.PageLimit(req.GetSize(), 25)
	sort := req.GetSort()
	if sort != "asc" && sort != "desc" {
		sort = "asc"
	}

	var count int64
	err = db.Table("block_receipt_transaction a").Where("a.sender=? or a.recipient=?", addr, addr).Count(&count).Error

	if err != nil {
		return nil, err
	}
	resp.Count = uint64(count)

	query := "SELECT a.action_hash,a.block_height,a.sender,a.recipient,a.amount,b.block_hash,b.timestamp FROM block_receipt_transaction a left join block b on b.block_height=a.block_height where a.sender=? or a.recipient=? order by a.id " + sort + " limit ? offset ?"
	rows, err := db.Raw(query, addr, addr, size, offset).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var actHash, sender, recipient, blkHash, amount string
	var blkHeight, timestamp uint64
	for rows.Next() {
		if err := rows.Scan(&actHash, &blkHeight, &sender, &recipient, &amount, &blkHash, &timestamp); err != nil {
			return nil, err
		}
		resp.Results = append(resp.Results, &api.EvmTransferDetailResult{
			ActHash:   actHash,
			TimeStamp: timestamp,
			BlkHeight: blkHeight,
			BlkHash:   blkHash,
			Sender:    sender,
			Recipient: recipient,
			Amount:    amount,
		})
	}
	return resp, nil
}

/*
select t.*,(select action_type from block_action_partition where action_hash=t.action_hash),(select timestamp from block where block_height=t.block_height) from ((select a.block_height,a.action_hash,a.amount,a.sender,a.recipient, 'xrc20' as rtype from token_erc20 a where a.sender='io15qr5fzpxsnp7garl4m7k355rafzqn8grrm0grz' or a.recipient='io15qr5fzpxsnp7garl4m7k355rafzqn8grrm0grz') union
        (SELECT a.block_height,a.action_hash,a.amount,a.sender,a.recipient, 'native' as rtype FROM block_action_partition a where a.sender='io15qr5fzpxsnp7garl4m7k355rafzqn8grrm0grz' or a.recipient='io15qr5fzpxsnp7garl4m7k355rafzqn8grrm0grz') union
        (SELECT a.block_height,a.action_hash,a.amount,a.sender,a.recipient,'evmtransfer' as rtype FROM block_receipt_transaction a where a.sender='io15qr5fzpxsnp7garl4m7k355rafzqn8grrm0grz' or a.recipient='io15qr5fzpxsnp7garl4m7k355rafzqn8grrm0grz'))t order by block_height asc limit 25 offset 0;

select t.* from ((select a.block_height,a.action_hash,a.amount,a.sender,a.recipient, 'xrc20' as rtype from token_erc20 a where a.sender='io1hp6y4eqr90j7tmul4w2wa8pm7wx462hq0mg4tw' or a.recipient='io1hp6y4eqr90j7tmul4w2wa8pm7wx462hq0mg4tw' order by block_height desc) union all
        (SELECT a.block_height,a.action_hash,a.amount,a.sender,a.recipient, 'native' as rtype FROM block_action_partition a where a.sender='io1hp6y4eqr90j7tmul4w2wa8pm7wx462hq0mg4tw' or a.recipient='io1hp6y4eqr90j7tmul4w2wa8pm7wx462hq0mg4tw' order by block_height desc) union all
        (SELECT a.block_height,a.action_hash,a.amount,a.sender,a.recipient,'evmtransfer' as rtype FROM block_receipt_transaction a where a.sender='io1hp6y4eqr90j7tmul4w2wa8pm7wx462hq0mg4tw' or a.recipient='io1hp6y4eqr90j7tmul4w2wa8pm7wx462hq0mg4tw' order by block_height desc))t  order by block_height desc limit 25 offset 30;
*/
func (s *ActionsService) GetAllActionsByAddress(ctx context.Context, req *api.ActionsRequest) (*api.AllActionsByAddressResponse, error) {
	resp := &api.AllActionsByAddressResponse{
		Count: 0,
	}
	db := db.DB()
	addr, err := common.NormalizeAddress("address", req.GetAddress())
	if err != nil {
		return nil, err
	}
	offset := common.PageOffsetOf(req.GetOffset())
	size := common.PageLimit(req.GetSize(), 25)
	sort := req.GetSort()
	if sort != "asc" && sort != "desc" {
		sort = "asc"
	}

	query := `(select a.block_height,a.action_hash,a.amount,a.sender,a.recipient, 'xrc20' as rtype from token_erc20 a where a.sender=? or a.recipient=?) union all (SELECT a.block_height,a.action_hash,a.amount,a.sender,a.recipient, 'native' as rtype FROM block_action_partition a where a.sender=? or a.recipient=?) union all (SELECT a.block_height,a.action_hash,a.amount,a.sender,a.recipient,'evmtransfer' as rtype FROM block_receipt_transaction a where a.sender=? or a.recipient=?)`
	coutQuery := `select count(*) from(` + query + `)c`
	var count int64
	err = db.Raw(coutQuery, addr, addr, addr, addr, addr, addr).Scan(&count).Error

	if err != nil {
		return nil, err
	}
	resp.Count = uint64(count)
	resQuery := `select t.*,(select action_type from block_action_partition where action_hash=t.action_hash),(select timestamp from block where block_height=t.block_height) from (` + query + `)t order by block_height ` + sort + ` limit ? offset ?`
	rows, err := db.Raw(resQuery, addr, addr, addr, addr, addr, addr, size, offset).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var actHash, sender, recipient, amount, actType, rtype string
	var blkHeight uint64
	var timestamp time.Time
	for rows.Next() {
		if err := rows.Scan(&blkHeight, &actHash, &amount, &sender, &recipient, &rtype, &actType, &timestamp); err != nil {
			return nil, err
		}
		var rType api.AllActionsByAddressResult_RecordType
		switch rtype {
		case "native":
			rType = api.AllActionsByAddressResult_NATIVE
		case "xrc20":
			rType = api.AllActionsByAddressResult_XRC20
		case "evmtransfer":
			rType = api.AllActionsByAddressResult_EVMTRANSFER
		}
		resp.Results = append(resp.Results, &api.AllActionsByAddressResult{
			ActHash:    actHash,
			TimeStamp:  uint64(timestamp.Unix()),
			ActType:    actType,
			BlkHeight:  blkHeight,
			Sender:     sender,
			Recipient:  recipient,
			Amount:     amount,
			RecordType: rType,
		})
	}
	return resp, nil
}

// ─── Added for iotex-kit modules-db migration ───

// normalizeIoAddress converts a 0x/0X hex address to its io1... bech32 form.
// io-prefixed and empty inputs are returned unchanged. Mirrors the inline
// normalization the other ActionsService handlers do.
func normalizeIoAddress(addr string) (string, error) {
	if len(addr) >= 2 && (addr[:2] == "0x" || addr[:2] == "0X") {
		a, err := address.FromHex(addr)
		if err != nil {
			return "", err
		}
		return a.String(), nil
	}
	return addr, nil
}

// GetMimoSwapVolume sums the amount a user received in a mimo-router swap for
// a specific token. Replaces kit mimo.mimo_swap_volume (erc20_transfers JOIN
// block_action filtered by router recipient + token contract + user recipient).
func (s *ActionsService) GetMimoSwapVolume(ctx context.Context, req *api.GetMimoSwapVolumeRequest) (*api.GetMimoSwapVolumeResponse, error) {
	if req.GetUserAddress() == "" || req.GetTokenContract() == "" || req.GetMimoRouter() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "user_address, token_contract and mimo_router are all required")
	}
	user, err := normalizeIoAddress(req.GetUserAddress())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid user_address: %v", err)
	}
	token, err := normalizeIoAddress(req.GetTokenContract())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid token_contract: %v", err)
	}
	router, err := normalizeIoAddress(req.GetMimoRouter())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid mimo_router: %v", err)
	}
	resp := &api.GetMimoSwapVolumeResponse{Amount: "0"}
	var row struct {
		Sum sql.NullString
	}
	// ba.recipient is filtered in WHERE, so the join is effectively inner.
	if err := db.DB().WithContext(ctx).Raw(
		`SELECT COALESCE(SUM(et.amount::numeric)::text, '0') AS sum
		FROM erc20_transfers et
		INNER JOIN block_action_partition ba ON et.action_hash = ba.action_hash
		WHERE ba.recipient = ?
			AND et.contract_address = ?
			AND et.recipient = ?`,
		router, token, user,
	).Scan(&row).Error; err != nil {
		return nil, errors.Wrap(err, "failed to compute mimo swap volume")
	}
	if row.Sum.Valid && row.Sum.String != "" {
		resp.Amount = row.Sum.String
	}
	return resp, nil
}
