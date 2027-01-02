fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let Err(error) = breaktest_db::run_studio(&args) {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
