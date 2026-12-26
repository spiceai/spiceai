# Default optimization level (used when RUST_PROFILE or DEV is not set)
OPT_LEVEL = --release
SPICED_NON_DEFAULT_FEATURES_WITH_FLAG := $(if $(SPICED_NON_DEFAULT_FEATURES),--features $(SPICED_NON_DEFAULT_FEATURES),)
SPICED_FEATURES := $(SPICED_NON_DEFAULT_FEATURES_WITH_FLAG)

ifdef REL_VERSION
	SPICED_FEATURES := --features release $(SPICED_NON_DEFAULT_FEATURES_WITH_FLAG)
endif

ifdef DEV
    SPICED_FEATURES := --features dev $(SPICED_NON_DEFAULT_FEATURES_WITH_FLAG)
    OPT_LEVEL = --profile dev
endif

# Override OPT_LEVEL with RUST_PROFILE if set
ifdef RUST_PROFILE
    OPT_LEVEL = --profile $(RUST_PROFILE)
endif

TARGET_DIR := $(or $(CARGO_TARGET_DIR),../../target)

ifdef SPICED_CUSTOM_FEATURES
	CUSTOM_FEATURES := --no-default-features --features "$(SPICED_CUSTOM_FEATURES)"
endif

.PHONY: all
all:
# When building with metal feature, skip Metal kernel precompilation to avoid requiring
# Xcode Metal Toolchain. Kernels are compiled at runtime instead.
# Set MISTRALRS_METAL_PRECOMPILE=1 to precompile (requires: xcodebuild -downloadComponent MetalToolchain)
ifneq ($(findstring metal,$(SPICED_NON_DEFAULT_FEATURES)$(SPICED_CUSTOM_FEATURES)),)
	$(eval export MISTRALRS_METAL_PRECOMPILE ?= 0)
endif
	cargo build --locked ${OPT_LEVEL} $(SPICED_FEATURES) --target-dir $(TARGET_DIR) $(CUSTOM_FEATURES)

# `RUSTFLAGS` would replace every flag from the cargo config files, the target CPU included.
.PHONY: dial9
dial9:
	@if [ -n "$$RUSTFLAGS$$CARGO_ENCODED_RUSTFLAGS" ]; then \
		echo "Unset RUSTFLAGS and CARGO_ENCODED_RUSTFLAGS: they override the flags in bin/spiced/.cargo" >&2; exit 1; \
	fi
	cargo build --locked ${OPT_LEVEL} --config .cargo/dial9.toml --features dial9 $(SPICED_FEATURES) --target-dir $(TARGET_DIR)/dial9 $(CUSTOM_FEATURES)
