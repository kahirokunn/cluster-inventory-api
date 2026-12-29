# The cert-manager manager ships verified upstream manifests alongside the binary.
#
# A manager directory may have an assets.mk. Its "assets" target writes into
# DEST the files that the manager needs beside its binary. The build of the
# binaries and of the image runs it when it exists.
CERT_MANAGER_VERSIONS := v1.21.4 v1.22.0
CERT_MANAGER_SHA_v1.21.4 := f991562a22be0eebbcc6d77da3cb12ae600648774a193f36233ecbeeff230e41
CERT_MANAGER_SHA_v1.22.0 := 31988d40b809e2a07393c3fbcb954601bc262fb50e2c6bfb394f8acf57a348fd

ASSETS_MAKEFILE := $(lastword $(MAKEFILE_LIST))
CERT_MANAGER_ASSETS = $(foreach v,$(CERT_MANAGER_VERSIONS),$(DEST)/cert-manager-$(v).yaml)

.PHONY: assets
assets: $(CERT_MANAGER_ASSETS)

$(DEST)/cert-manager-%.yaml: $(ASSETS_MAKEFILE)
	mkdir -p $(@D)
	curl -fsSL --retry 3 "https://github.com/cert-manager/cert-manager/releases/download/$*/cert-manager.yaml" -o $@.tmp
	echo "$(CERT_MANAGER_SHA_$*)  $@.tmp" | shasum -a 256 -c -
	mv $@.tmp $@
