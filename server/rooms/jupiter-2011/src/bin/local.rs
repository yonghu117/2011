fn main() -> Result<(), String> {
    cysj_room_mock::run_from_env_blocking::<jupiter_2011_room::GameRoom>()
}
