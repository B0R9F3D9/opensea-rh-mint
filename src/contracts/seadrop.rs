use alloy::primitives::{Address, U256};
use alloy::sol;
use alloy::sol_types::{SolCall, SolEvent};

sol! {
    #[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct PublicDrop {
        uint80 mintPrice;
        uint48 startTime;
        uint48 endTime;
        uint16 maxTotalMintableByWallet;
        uint16 feeBps;
        bool restrictFeeRecipients;
    }

    #[sol(rpc)]
    interface ISeaDrop {
        function mintPublic(
            address nftContract,
            address feeRecipient,
            address minterIfNotPayer,
            uint256 quantity
        ) external payable;

        function getPublicDrop(address nftContract) external view returns (PublicDrop memory);
        function getAllowedFeeRecipients(address nftContract) external view returns (address[] memory);
    }

    #[sol(rpc)]
    interface IERC721 {
        function balanceOf(address owner) external view returns (uint256);
        event Transfer(address indexed from, address indexed to, uint256 indexed tokenId);
    }

    #[sol(rpc)]
    interface IArbGasInfo {
        function getPricesInWei() external view returns (
            uint256 perL2Tx,
            uint256 perL1CalldataByte,
            uint256 perStorageAllocation,
            uint256 perArbGasBase,
            uint256 perArbGasCongestion,
            uint256 perArbGasTotal
        );
    }
}

pub const ARB_GAS_INFO_ADDRESS: Address = Address::new([
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x6c,
]);

pub fn encode_mint_public_calldata(
    nft_contract: Address,
    fee_recipient: Address,
    minter: Address,
    quantity: u64,
) -> Vec<u8> {
    let call = ISeaDrop::mintPublicCall {
        nftContract: nft_contract,
        feeRecipient: fee_recipient,
        minterIfNotPayer: minter,
        quantity: U256::from(quantity),
    };
    call.abi_encode()
}

/// Parses receipt logs for ERC-721 Transfer(from=address(0), to=minter, tokenId) events.
pub fn parse_mint_transfers(
    logs: &[alloy::rpc::types::Log],
    nft_contract: Address,
    minter: Address,
) -> Vec<U256> {
    let mut token_ids = Vec::new();
    let transfer_signature = IERC721::Transfer::SIGNATURE_HASH;

    for log in logs {
        if log.address() != nft_contract {
            continue;
        }
        let topics = log.topics();
        if topics.len() == 4 && topics[0] == transfer_signature {
            let from = Address::from_slice(&topics[1][12..32]);
            let to = Address::from_slice(&topics[2][12..32]);
            if from == Address::ZERO && to == minter {
                let token_id = U256::from_be_bytes(topics[3].0);
                token_ids.push(token_id);
            }
        }
    }
    token_ids
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mint_public_selector() {
        // mintPublic(address,address,address,uint256) selector should be 4 bytes
        assert_eq!(ISeaDrop::mintPublicCall::SELECTOR.len(), 4);
        let calldata = encode_mint_public_calldata(
            Address::ZERO,
            Address::ZERO,
            Address::ZERO,
            1,
        );
        assert_eq!(&calldata[..4], &ISeaDrop::mintPublicCall::SELECTOR);
        // 4 bytes selector + 4 * 32 bytes = 132 bytes
        assert_eq!(calldata.len(), 132);
        // Ensure minterIfNotPayer slot (3rd parameter: bytes 68..100) is exactly 32 zero bytes
        assert_eq!(&calldata[68..100], &[0u8; 32]);
    }

    #[test]
    fn test_parse_mint_transfers() {
        use alloy::primitives::{B256, Bytes};
        use alloy::rpc::types::Log;

        let nft_contract = Address::repeat_byte(0x11);
        let minter = Address::repeat_byte(0x22);

        let mut topics = Vec::new();
        topics.push(IERC721::Transfer::SIGNATURE_HASH);
        let from_bytes = [0u8; 32];
        topics.push(B256::from(from_bytes));
        let mut to_bytes = [0u8; 32];
        to_bytes[12..32].copy_from_slice(minter.as_slice());
        topics.push(B256::from(to_bytes));
        topics.push(B256::from(U256::from(777)));

        let log = Log {
            inner: alloy::primitives::Log {
                address: nft_contract,
                data: alloy::primitives::LogData::new_unchecked(topics, Bytes::new()),
            },
            ..Default::default()
        };

        let parsed = parse_mint_transfers(&[log], nft_contract, minter);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0], U256::from(777));
    }
}
