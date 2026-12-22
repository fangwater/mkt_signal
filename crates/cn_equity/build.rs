fn main() {
    println!("cargo:rerun-if-env-changed=EMT_SDK_DIR");
    println!("cargo:rerun-if-changed=cpp/emt_l2_bridge.cpp");
    println!("cargo:rerun-if-changed=cpp/emt_l2_bridge.h");
    println!("cargo:rerun-if-changed=cpp/emt_trade_bridge.cpp");
    println!("cargo:rerun-if-changed=cpp/emt_trade_bridge.h");
    #[cfg(feature = "emt-sdk")]
    {
        let sdk = std::path::PathBuf::from(
            std::env::var_os("EMT_SDK_DIR")
                .expect("emt-sdk requires EMT_SDK_DIR containing the official EMT include files"),
        );
        for name in [
            "quote_api_lv2.h",
            "quote_struct_lv2.h",
            "quote_sse_define.h",
            "quote_sze_define.h",
            "emt_trader_api.h",
            "emt_api_struct.h",
            "emt_api_struct_common.h",
            "emt_api_data_type.h",
            "eoms_api_struct.h",
        ] {
            assert!(sdk.join(name).is_file(), "missing {name} in EMT_SDK_DIR");
            println!("cargo:rerun-if-changed={}", sdk.join(name).display());
        }
        let sdk = sdk.to_str().expect("SDK path must be UTF-8");
        println!("cargo:rustc-env=EMT_SDK_DIR={sdk}");
        cc::Build::new()
            .cpp(true)
            .std("c++17")
            .flag("-isystem")
            .flag(sdk)
            .include("cpp")
            .file("cpp/emt_l2_bridge.cpp")
            .file("cpp/emt_trade_bridge.cpp")
            .warnings(true)
            .compile("cn_equity_emt_bridge");
        println!("cargo:rustc-link-lib=dl");
    }
}
