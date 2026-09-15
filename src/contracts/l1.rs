use alloy::sol;

sol! {
    #[sol(rpc)]
    interface ISequencerInbox {
        function isBatchPoster(address addr) external view returns (bool);
    }
}
