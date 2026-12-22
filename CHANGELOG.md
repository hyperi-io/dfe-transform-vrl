# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [1.1.53](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.52...v1.1.53) (2026-12-22)

### What's Changed
* fix: rebuild on scalo 2.14.64 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/185
* fix(ci): grant id-token write for release signing by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/186
* fix(build): add pclmulqdq to the local x86_64 CPU floor by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/187
* fix: move to vrl 0.38 to match dfe-transform-vector by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/189
* fix: add TLS to the gRPC Push listener and sink by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/188
* fix(deps): move to scalo 2.14.68 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/190
* fix(security): move serde_json to 1.0.157 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/192
* fix: add production plaintext opt-ins by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/193
* fix(test): retry a backpressured send in kafka_tls by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/194
* fix(tls): move to scalo 2.14.73 and cnsa2 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/195
* fix(tls): add a releases exception to the version check by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/196
* fix(deps): move to scalo 2.14.74 and grippo 0.4.0 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/197
* fix(deps): move serde to 1.0.230 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/198
* fix(engine): use grippo's chrono dialect by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/199
* docs(bench): find the bench binary with cargo bench --no-run by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/200
* fix(security): skip filebeat CSV detection without a timestamp by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/201
* test(fuzz): add hostile-input fuzz targets and a seed test by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/202
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.8 by @renovate[bot] in https://github.com/hyperi-io/dfe-transform-vrl/pull/205
* fix: run parse_groks on grippo 0.5 grok, scalo 2.14.81 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/207
* fix(deps): move to grippo 0.5.1 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/208
* fix(test): print grok timings instead of asserting them by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/209
* fix(grok): run every filebeat parse_groks call on grippo 0.5.3 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/210
* fix(deps): move to grippo 0.5.4 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/211
* fix: remove dead code and wire enrichment metrics by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/212
* fix: load config through scalo load_typed by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/213
* fix: enrichment tables on grippo, full TLP ids by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/214
* fix(docs): redraw two diagrams to the house style by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/215
* test(bench): add the instr bench on bench-harness by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/216
* fix(deps): take scalo 2.14.83 and grippo 0.5.7 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/217
* fix(deps): update rust-dependencies by @renovate[bot] in https://github.com/hyperi-io/dfe-transform-vrl/pull/206
* fix(deps): move to scalo 2.14.84 and grippo 0.5.10 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/218

## [1.1.52](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.51...v1.1.52) (2026-12-01)

### What's Changed
* fix(docs): set the house diagram frontmatter and name caption elements by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/174
* fix: rebuild on scalo 2.14.48 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/175
* fix(filebeat): parse integers as base 10 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/176
* fix(filebeat): take the subdomain as the prefix of the name by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/177
* fix: rebuild on scalo 2.14.52 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/179

## [1.1.51](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.50...v1.1.51) (2026-11-27)

### What's Changed
* fix: reject VRL file and inflate functions by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/173

## [1.1.50](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.49...v1.1.50) (2026-11-23)

### What's Changed
* fix(ci): default main releases to candidates by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/163
* fix: rebuild on scalo 2.14.33 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/164
* fix(deps): url 2.5.9 for RUSTSEC-2026-0592 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vrl/pull/165

## [1.1.49](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.48...v1.1.49) (2026-11-19)

### Bug Fixes

* **config:** warn on memory config and feed gate on direct mode ([#153](https://github.com/hyperi-io/dfe-transform-vrl/issues/153)) ([eb87c9b](https://github.com/hyperi-io/dfe-transform-vrl/commit/eb87c9b7eb137012f7c80c700e54aa8d89c587cb))
* **deps:** update Rust dependencies ([c11ce6d](https://github.com/hyperi-io/dfe-transform-vrl/commit/c11ce6df6ddec849e732b437635e8f1149d4234c))
* **scalo:** rebuild on 2.14.32 ([e0a0fea](https://github.com/hyperi-io/dfe-transform-vrl/commit/e0a0fea1acce8d363d1d26fffe1488a87f4774ea)), closes [#142](https://github.com/hyperi-io/dfe-transform-vrl/issues/142)
* **security:** bump libz-sys to 1.1.33 ([72d325b](https://github.com/hyperi-io/dfe-transform-vrl/commit/72d325b1031445c997bd3a268d6197a94ace5d54))
* **tests:** add a Cisco Meraki ip_flow_end filebeat case ([#154](https://github.com/hyperi-io/dfe-transform-vrl/issues/154)) ([01945ce](https://github.com/hyperi-io/dfe-transform-vrl/commit/01945cebd5dcc98c9bed9dc139acfedb6532d8ec))
* **tests:** replace the filebeat test archive with synthetic cases ([#152](https://github.com/hyperi-io/dfe-transform-vrl/issues/152)) ([afe22c7](https://github.com/hyperi-io/dfe-transform-vrl/commit/afe22c728e6a2fd12469b5f76bead0e5fbfc1d56))

## [1.1.48](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.47...v1.1.48) (2026-11-15)

### Bug Fixes

* **deps:** take rustix 1.1.6 and drop unused advisory ignores ([b63b3e4](https://github.com/hyperi-io/dfe-transform-vrl/commit/b63b3e4b6fd4a74e1710651001f4af78ccdd4748))
* **scalo:** rebuild on 2.14.30 ([#150](https://github.com/hyperi-io/dfe-transform-vrl/issues/150)) ([c832a09](https://github.com/hyperi-io/dfe-transform-vrl/commit/c832a09cb410f1e18e2eb29b0d6bf93f657da919))

## [1.1.47](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.46...v1.1.47) (2026-11-11)

### Bug Fixes

* **scalo:** rebuild on 2.14.29 ([12fb242](https://github.com/hyperi-io/dfe-transform-vrl/commit/12fb2421b1ed664324f72370deeca85dfdd6f995))

## [1.1.46](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.45...v1.1.46) (2026-11-10)

### Bug Fixes

* **ci:** drop Namespace runners, add test-tier ([5470a6e](https://github.com/hyperi-io/dfe-transform-vrl/commit/5470a6e0d3910145a9149e0c36643e4ec67619fa))
* **transform-vrl:** rebuild on scalo 2.14.28 ([#140](https://github.com/hyperi-io/dfe-transform-vrl/issues/140)) ([10f7d33](https://github.com/hyperi-io/dfe-transform-vrl/commit/10f7d33fb6291fc03447574c530651452f025f7c))

## [1.1.45](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.44...v1.1.45) (2026-11-09)

### Bug Fixes

* **deps:** update rust-dependencies ([87fc79f](https://github.com/hyperi-io/dfe-transform-vrl/commit/87fc79f6f9b5b366cd92ae3ecf1237cc8d3f2e73))
* **deps:** update rust-dependencies ([#136](https://github.com/hyperi-io/dfe-transform-vrl/issues/136)) ([88991e5](https://github.com/hyperi-io/dfe-transform-vrl/commit/88991e520f7091bae85433f80172c27f1789370a))
* **renovate:** keep the 7-day release age on the vrl hold ([8f02efe](https://github.com/hyperi-io/dfe-transform-vrl/commit/8f02efe40c0e17f120aeba1ae1c712f3d1345826))
* **scalo:** rebuild on scalo 2.14.27 ([#138](https://github.com/hyperi-io/dfe-transform-vrl/issues/138)) ([5bca35e](https://github.com/hyperi-io/dfe-transform-vrl/commit/5bca35e1fc41182f46826534f57cfe1700725fc0))

## [1.1.44](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.43...v1.1.44) (2026-11-03)

### Bug Fixes

* rebuild on scalo 2.14.26 ([0ac4ff8](https://github.com/hyperi-io/dfe-transform-vrl/commit/0ac4ff8331bd1607be3e5b37210de167d12b31ad))

## [1.1.43](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.42...v1.1.43) (2026-11-03)

### Bug Fixes

* read env under DFE_TRANSFORM_VRL_ only ([#131](https://github.com/hyperi-io/dfe-transform-vrl/issues/131)) ([8a42683](https://github.com/hyperi-io/dfe-transform-vrl/commit/8a42683cabb73ceb1aa4d4ee1003e926f60e8349))

## [1.1.42](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.41...v1.1.42) (2026-11-02)

### Bug Fixes

* **deps:** update pulldown-cmark to 0.13.6 ([e1a3a06](https://github.com/hyperi-io/dfe-transform-vrl/commit/e1a3a06e192ffb0fa95246ca38f05b2db0a8f704))
* **deps:** update redpandadata/redpanda Docker tag to v26.2.6 ([#127](https://github.com/hyperi-io/dfe-transform-vrl/issues/127)) ([fc08cbf](https://github.com/hyperi-io/dfe-transform-vrl/commit/fc08cbf66cb8de741fba9d706e2b20480fc1570b))
* **image:** restore curl for wait-for-engine ([7a92edc](https://github.com/hyperi-io/dfe-transform-vrl/commit/7a92edc637a6bda3132c77f2f128d409a01d6d22))

## [1.1.41](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.40...v1.1.41) (2026-11-02)

### Bug Fixes

* take vrl 0.35.0 so NaN float arithmetic fails the record ([#124](https://github.com/hyperi-io/dfe-transform-vrl/issues/124)) ([bbcb4d6](https://github.com/hyperi-io/dfe-transform-vrl/commit/bbcb4d6531260f612be3aa8d986f946c75564c60))
* **vrl:** repair enrichment, update scalo and add a file DLQ ([#126](https://github.com/hyperi-io/dfe-transform-vrl/issues/126)) ([169c539](https://github.com/hyperi-io/dfe-transform-vrl/commit/169c539d1583b2bffca5d80d2e817eeec159771b))

## [1.1.40](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.39...v1.1.40) (2026-10-29)

### Bug Fixes

* 2.2.2 round on scalo 2.14.22 ([#122](https://github.com/hyperi-io/dfe-transform-vrl/issues/122)) ([08e89ae](https://github.com/hyperi-io/dfe-transform-vrl/commit/08e89ae1e434886c49cdf906786b48dc0a3f0f75))
* bring the clippy config to the baseline ([#121](https://github.com/hyperi-io/dfe-transform-vrl/issues/121)) ([ecd9cb7](https://github.com/hyperi-io/dfe-transform-vrl/commit/ecd9cb7dc911cae7403b4b638fb31119d5534358))
* **security:** take libz-sys 1.1.31 for RUSTSEC-2026-0418 ([#123](https://github.com/hyperi-io/dfe-transform-vrl/issues/123)) ([3c21386](https://github.com/hyperi-io/dfe-transform-vrl/commit/3c213866e3ab460861c3345bdf2b9b6b31669a40))

## [1.1.39](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.38...v1.1.39) (2026-10-28)

### Bug Fixes

* accept the zstd and block-buffer advisories with per-advisory reachability ([#116](https://github.com/hyperi-io/dfe-transform-vrl/issues/116)) ([303f16f](https://github.com/hyperi-io/dfe-transform-vrl/commit/303f16fd95d3fe18a482639066b0b2f19d02dd92)), closes [#114](https://github.com/hyperi-io/dfe-transform-vrl/issues/114)
* declare the repo classification as product ([#115](https://github.com/hyperi-io/dfe-transform-vrl/issues/115)) ([ccc859a](https://github.com/hyperi-io/dfe-transform-vrl/commit/ccc859a1b08097a5678a989f6010965462acaf15))
* rebuild on scalo 2.14.21 ([4847c29](https://github.com/hyperi-io/dfe-transform-vrl/commit/4847c292a7ea5ec5c4a674695cf952e90e807f67))
* take pulldown-cmark to 0.13.5 for RUSTSEC-2026-0414 ([#119](https://github.com/hyperi-io/dfe-transform-vrl/issues/119)) ([0732a07](https://github.com/hyperi-io/dfe-transform-vrl/commit/0732a07326614c6d85beaf1a897d44e1d985d1c0))

## [1.1.38](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.37...v1.1.38) (2026-10-24)

### Bug Fixes

* take scalo 2.14.20 and ctutils 0.4.5 ([#113](https://github.com/hyperi-io/dfe-transform-vrl/issues/113)) ([08353a3](https://github.com/hyperi-io/dfe-transform-vrl/commit/08353a3689884a95bf506fb6cd765dc78975cdae))

## [1.1.37](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.36...v1.1.37) (2026-10-20)

### Bug Fixes

* rebuild on scalo 2.14.18 ([#110](https://github.com/hyperi-io/dfe-transform-vrl/issues/110)) ([e795990](https://github.com/hyperi-io/dfe-transform-vrl/commit/e7959906975b833b8266201c2de8ed513ab8a717))

## [1.1.36](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.35...v1.1.36) (2026-10-17)

### Bug Fixes

* read the Kafka SASL mechanism from env ([#108](https://github.com/hyperi-io/dfe-transform-vrl/issues/108)) ([2fe08f4](https://github.com/hyperi-io/dfe-transform-vrl/commit/2fe08f4ce0cef993c12fa13373e5d4f63ec74a60))
* rebuild on scalo 2.14.17 ([75ad171](https://github.com/hyperi-io/dfe-transform-vrl/commit/75ad171477c94b5b86e485cd251f3e3970169afd))

## [1.1.35](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.34...v1.1.35) (2026-10-15)

### Bug Fixes

* rebuild on scalo 2.14.15 and rustls 0.23.46 ([07445be](https://github.com/hyperi-io/dfe-transform-vrl/commit/07445be3ecae701c08cd15c13d6827d2cdf47f84))

## [1.1.34](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.33...v1.1.34) (2026-10-14)

### Bug Fixes

* rebuild on scalo 2.14.13 and parse YAML through it ([#106](https://github.com/hyperi-io/dfe-transform-vrl/issues/106)) ([9210932](https://github.com/hyperi-io/dfe-transform-vrl/commit/921093233040fe4ee2c8c3bc75090d8f48b5dc67))

## [1.1.33](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.32...v1.1.33) (2026-10-12)

### Bug Fixes

* rebuild on scalo 2.14.9 ([be2006a](https://github.com/hyperi-io/dfe-transform-vrl/commit/be2006ade48c201642b83f166a95413dcc7b5e50))

## [1.1.32](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.31...v1.1.32) (2026-10-11)

### Bug Fixes

* move to scalo 2.14.6, drop emit-chart ([fa40c9b](https://github.com/hyperi-io/dfe-transform-vrl/commit/fa40c9b9556a0da5eca81eb1db6cef21250fb12f))
* set the OCI title and description on the transform-vrl deployment contract ([#101](https://github.com/hyperi-io/dfe-transform-vrl/issues/101)) ([3c0525b](https://github.com/hyperi-io/dfe-transform-vrl/commit/3c0525b7de60dc5c58883b507f2686645353ca19))

## [1.1.31](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.30...v1.1.31) (2026-10-09)

### Bug Fixes

* emit deployment contract v4 ([#97](https://github.com/hyperi-io/dfe-transform-vrl/issues/97)) ([bd4d81e](https://github.com/hyperi-io/dfe-transform-vrl/commit/bd4d81e193e93f0aadbdc2ba10e6031a51d35935))
* list otel_tracing among the scalo sections ([#100](https://github.com/hyperi-io/dfe-transform-vrl/issues/100)) ([4eb8366](https://github.com/hyperi-io/dfe-transform-vrl/commit/4eb8366c55e521e98a04fe12a2f310c9c4687463))
* stop warning that scalo never reads the --config file ([#98](https://github.com/hyperi-io/dfe-transform-vrl/issues/98)) ([f3a8151](https://github.com/hyperi-io/dfe-transform-vrl/commit/f3a8151ad5ede00bc9cdb50a01908635d458d3a1))
* switch off telemetry in the smoke tests ([#99](https://github.com/hyperi-io/dfe-transform-vrl/issues/99)) ([13e630b](https://github.com/hyperi-io/dfe-transform-vrl/commit/13e630b2ab631b53ad7e66c0c9f16ec447f63388))

## [1.1.30](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.29...v1.1.30) (2026-10-06)

### Bug Fixes

* clear clippy 1.99 lints ([#94](https://github.com/hyperi-io/dfe-transform-vrl/issues/94)) ([dc92137](https://github.com/hyperi-io/dfe-transform-vrl/commit/dc92137f4644eabf86b1b5813dbafda5721f3262)), closes [#510](https://github.com/hyperi-io/dfe-transform-vrl/issues/510)
* move to scalo 2.14.1, PGO and BOLT on, GA deps pass ([#95](https://github.com/hyperi-io/dfe-transform-vrl/issues/95)) ([63bf6b2](https://github.com/hyperi-io/dfe-transform-vrl/commit/63bf6b23d56582d7cba0453670320333e997fe51)), closes [hyperi-io/scalo-rs#281](https://github.com/hyperi-io/scalo-rs/issues/281)
* pgo workload, security log flood, ga items ([#93](https://github.com/hyperi-io/dfe-transform-vrl/issues/93)) ([64bb2b0](https://github.com/hyperi-io/dfe-transform-vrl/commit/64bb2b0e1e84f7e3a5a0f5092fc78cb2ae2699d4))
* **test:** run the Kafka test broker on the JVM image ([#92](https://github.com/hyperi-io/dfe-transform-vrl/issues/92)) ([87351aa](https://github.com/hyperi-io/dfe-transform-vrl/commit/87351aa53ece9ed52a78b6b1e8ef402a57cbcfa0))

## [1.1.29](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.28...v1.1.29) (2026-09-27)

### Bug Fixes

* drop the JFrog registry from the cargo config ([#87](https://github.com/hyperi-io/dfe-transform-vrl/issues/87)) ([f4f5266](https://github.com/hyperi-io/dfe-transform-vrl/commit/f4f5266438f1aac386b120a14de7c7fe37701156))
* rebuild on scalo 2.13.1 ([4c9547a](https://github.com/hyperi-io/dfe-transform-vrl/commit/4c9547a4f604395c3f49708526f3f1dc142ad2c2))
* stop naming our dev cluster in test docs ([#88](https://github.com/hyperi-io/dfe-transform-vrl/issues/88)) ([92c5b89](https://github.com/hyperi-io/dfe-transform-vrl/commit/92c5b899bd7252202312b256ebe81b09c2dd6d1b))

## [1.1.28](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.27...v1.1.28) (2026-09-27)

### Bug Fixes

* clear the CI warnings vrl owns ([#82](https://github.com/hyperi-io/dfe-transform-vrl/issues/82)) ([8cf4648](https://github.com/hyperi-io/dfe-transform-vrl/commit/8cf46481aa5f799a678913233f918a18e0e3ae08))
* hold source acks until records are delivered ([#85](https://github.com/hyperi-io/dfe-transform-vrl/issues/85)) ([d06a70c](https://github.com/hyperi-io/dfe-transform-vrl/commit/d06a70c08dc94a91d48fed53b7156a388d6cb806))
* meter the sink by the transport it uses, count each record once ([#83](https://github.com/hyperi-io/dfe-transform-vrl/issues/83)) ([035a640](https://github.com/hyperi-io/dfe-transform-vrl/commit/035a640d7ceb7b9bb602011956185f38950b0265))
* **metrics:** count each record error once ([#84](https://github.com/hyperi-io/dfe-transform-vrl/issues/84)) ([e18bdae](https://github.com/hyperi-io/dfe-transform-vrl/commit/e18bdae6e46b077703c3286817a44fb6f83ada75))

## [1.1.27](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.26...v1.1.27) (2026-09-24)

### Bug Fixes

* rebuild on scalo 2.12.9 ([ba78cb2](https://github.com/hyperi-io/dfe-transform-vrl/commit/ba78cb2a86b09c5372d7711f303ba991224cfbcd))

## [1.1.26](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.25...v1.1.26) (2026-09-24)

### Bug Fixes

* rebuild on scalo 2.12.7, retry on backpressure ([415e9c7](https://github.com/hyperi-io/dfe-transform-vrl/commit/415e9c7105b4470bf54cd84178f89f5e8802afca))

## [1.1.25](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.24...v1.1.25) (2026-09-24)

### Bug Fixes

* **chart:** render the ScaledObject at all, and let the scaler authenticate ([#65](https://github.com/hyperi-io/dfe-transform-vrl/issues/65)) ([be16797](https://github.com/hyperi-io/dfe-transform-vrl/commit/be16797bfd94ad7cf3f3951731ee2d091dfb1171))
* **ci:** release vocabulary, and drop the retired spike channel ([#74](https://github.com/hyperi-io/dfe-transform-vrl/issues/74)) ([e1f3e4e](https://github.com/hyperi-io/dfe-transform-vrl/commit/e1f3e4ea04caf6046dc1b879cdb678421191477c))
* **ci:** skip PGO and BOLT for the rc.14 workstream ([#76](https://github.com/hyperi-io/dfe-transform-vrl/issues/76)) ([e61f21a](https://github.com/hyperi-io/dfe-transform-vrl/commit/e61f21a64fa398a4f69719f24a4ba7263838f1bb))
* derive the KEDA trigger auth from the source config ([#70](https://github.com/hyperi-io/dfe-transform-vrl/issues/70)) ([bbe7889](https://github.com/hyperi-io/dfe-transform-vrl/commit/bbe78892af8504261ee6833120e17d50acc0c4b0)), closes [#42](https://github.com/hyperi-io/dfe-transform-vrl/issues/42)
* **docs:** add the README Context section and an architecture doc ([#72](https://github.com/hyperi-io/dfe-transform-vrl/issues/72)) ([3de66d6](https://github.com/hyperi-io/dfe-transform-vrl/commit/3de66d617eaf450a98c45f3b756db1e8bfb999c4)), closes [#37](https://github.com/hyperi-io/dfe-transform-vrl/issues/37) [#65](https://github.com/hyperi-io/dfe-transform-vrl/issues/65) [#70](https://github.com/hyperi-io/dfe-transform-vrl/issues/70)
* **docs:** name scalo, not rustlib ([#73](https://github.com/hyperi-io/dfe-transform-vrl/issues/73)) ([65a08fc](https://github.com/hyperi-io/dfe-transform-vrl/commit/65a08fc8c4d002d7fd0f4357de8c6150eb735fad))
* feed the memory gauges from the guard ([#69](https://github.com/hyperi-io/dfe-transform-vrl/issues/69)) ([c09180b](https://github.com/hyperi-io/dfe-transform-vrl/commit/c09180b1ec099dc68f9f7bbdf6c786ac2e036fd7)), closes [#53](https://github.com/hyperi-io/dfe-transform-vrl/issues/53)
* fill the metrics manifest and patch rustls ([#68](https://github.com/hyperi-io/dfe-transform-vrl/issues/68)) ([598717f](https://github.com/hyperi-io/dfe-transform-vrl/commit/598717fb10f269c43d5358bbe542e9ee41eabe43)), closes [#60](https://github.com/hyperi-io/dfe-transform-vrl/issues/60)
* rebuild on scalo 2.12.6 with release consent ([43ea5a6](https://github.com/hyperi-io/dfe-transform-vrl/commit/43ea5a67f29e7762a3a9991f1f7bf2774bb7e463))
* **tests:** ask Cargo for the binary path instead of guessing it ([#75](https://github.com/hyperi-io/dfe-transform-vrl/issues/75)) ([5393ada](https://github.com/hyperi-io/dfe-transform-vrl/commit/5393adac4d817aed3123f5e8cadc2862ad0e9f49))

## [1.1.24](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.23...v1.1.24) (2026-09-16)

### Bug Fixes

* mark the Kafka passwords secret and refuse a credential that cannot authenticate ([8a96383](https://github.com/hyperi-io/dfe-transform-vrl/commit/8a9638312e4b31d53692679d3a128cd03fbba79a)), closes [#59](https://github.com/hyperi-io/dfe-transform-vrl/issues/59) [#43](https://github.com/hyperi-io/dfe-transform-vrl/issues/43) [hyperi-io/scalo-rs#110](https://github.com/hyperi-io/scalo-rs/issues/110) [#59](https://github.com/hyperi-io/dfe-transform-vrl/issues/59)

## [1.1.23](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.22...v1.1.23) (2026-09-12)

### Bug Fixes

* **config:** idle with no program instead of failing at compile ([#57](https://github.com/hyperi-io/dfe-transform-vrl/issues/57)) ([ec71928](https://github.com/hyperi-io/dfe-transform-vrl/commit/ec71928e18c4a9c92db0140ffaa0fabe516d9eaa))
* **engine:** refuse to start when the limit cannot compile the VRL ([#55](https://github.com/hyperi-io/dfe-transform-vrl/issues/55)) ([18bb437](https://github.com/hyperi-io/dfe-transform-vrl/commit/18bb43710da775b283a7b6bf333d36d5e85d9b9d))
* rebuild on scalo 2.12.2 ([fcadca9](https://github.com/hyperi-io/dfe-transform-vrl/commit/fcadca9576da388f77b0f32f9d68085d56d388d6))

## [1.1.22](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.21...v1.1.22) (2026-09-10)

### Bug Fixes

* **config:** read the Kafka SASL credentials the chart injects ([237996b](https://github.com/hyperi-io/dfe-transform-vrl/commit/237996bb077396c7dbc2e103ae1d4500974c6973))
* **config:** stop accepting settings that reach nothing ([f695207](https://github.com/hyperi-io/dfe-transform-vrl/commit/f695207973847d67c5d673f6808be82734404e08))
* **deps:** floor scalo at the 2.12.1 we build against ([2085be2](https://github.com/hyperi-io/dfe-transform-vrl/commit/2085be2cf6e7a75b010b79fb8023d3ca714ee702))

## [1.1.21](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.20...v1.1.21) (2026-09-09)

### Bug Fixes

* **deps:** rkyv 0.8.18 clears the three August RUSTSECs ([7995392](https://github.com/hyperi-io/dfe-transform-vrl/commit/7995392b7a9f9b64b32cd37fb936f57374e2e602))
* direct transport with a push listener and grpc sink ([dc0204b](https://github.com/hyperi-io/dfe-transform-vrl/commit/dc0204b878d48cb86f78522eb8a55669c2ae0dfa))
* **enrichment:** reject a condition on an unknown column at compile time ([0259c48](https://github.com/hyperi-io/dfe-transform-vrl/commit/0259c485f07a2fbec176a5936f836c7d6e9b56bc))
* **enrichment:** seven contract bugs found against the vector 0.58.0 oracle ([3d2f6fa](https://github.com/hyperi-io/dfe-transform-vrl/commit/3d2f6fa851271c55054f07118f4fc9e5b3bfff8f))
* keda scaler reads the source config, not a kafka block ([fc9f11a](https://github.com/hyperi-io/dfe-transform-vrl/commit/fc9f11adc848bef5ab61b440fb1e525e7efbb6e3))
* rebuild on scalo 2.12.1 ([671368f](https://github.com/hyperi-io/dfe-transform-vrl/commit/671368f5adcb63ac765d6ba8d53f01f8c27fdb1e))
* the filebeat corpus proved through the app and a real broker ([7884446](https://github.com/hyperi-io/dfe-transform-vrl/commit/7884446659ae819d46be6b91659fb3549953287e))
* the pgo workload probes readiness on the metrics server ([5d1cea4](https://github.com/hyperi-io/dfe-transform-vrl/commit/5d1cea4a9703c6728615ff16fd71352b9a39ab67))

## [1.1.20](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.19...v1.1.20) (2026-08-28)

### Bug Fixes

* version check on by default via the releases endpoint ([a50f7db](https://github.com/hyperi-io/dfe-transform-vrl/commit/a50f7db7004390a6958dc76719cc535bc86e5756))

## [1.1.19](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.18...v1.1.19) (2026-08-27)

### Bug Fixes

* scalo 2.10.14 + startup version check ([6d456b0](https://github.com/hyperi-io/dfe-transform-vrl/commit/6d456b0ccc0806d4a8e81426546aec1ce0f1790f))

## [1.1.18](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.17...v1.1.18) (2026-08-23)

### Bug Fixes

* **deps:** clear three rustsec advisories in the lock ([a8b3faf](https://github.com/hyperi-io/dfe-transform-vrl/commit/a8b3faf651c2c058a6bad47f9c7b44b3ea95a318))

## [1.1.17](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.16...v1.1.17) (2026-08-23)

### Bug Fixes

* **deps:** adopt scalo 2.10.13 ([#33](https://github.com/hyperi-io/dfe-transform-vrl/issues/33)) ([2ec86b7](https://github.com/hyperi-io/dfe-transform-vrl/commit/2ec86b7d6f1d4a6aa7e41e6634f54eafa0d3153d))

## [1.1.16](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.15...v1.1.16) (2026-08-18)

## [1.1.15](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.14...v1.1.15) (2026-08-18)

## [1.1.14](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.13...v1.1.14) (2026-08-17)

## [1.1.13](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.12...v1.1.13) (2026-08-04)

## [1.1.12](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.11...v1.1.12) (2026-08-03)

## [1.1.5](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.4...v1.1.5) (2026-05-20)


### Bug Fixes

* **release:** force patch bump v1.1.5 ([2df03f1](https://github.com/hyperi-io/dfe-transform-vrl/commit/2df03f14db488925172387f0277e84ccadc59273))

## [1.1.4](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.3...v1.1.4) (2026-05-19)


### Bug Fixes

* resolve GH issues [#9](https://github.com/hyperi-io/dfe-transform-vrl/issues/9), [#10](https://github.com/hyperi-io/dfe-transform-vrl/issues/10), [#11](https://github.com/hyperi-io/dfe-transform-vrl/issues/11) plus regression tests ([1a7e29c](https://github.com/hyperi-io/dfe-transform-vrl/commit/1a7e29c85e63e3c5c6d79f1109d8248898b028ee))
* update integration test for [#9](https://github.com/hyperi-io/dfe-transform-vrl/issues/9) file-not-found behaviour ([6efd078](https://github.com/hyperi-io/dfe-transform-vrl/commit/6efd078b8d8cac3a2a50a92839c201a2c16fa4a9))

## [1.1.3](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.2...v1.1.3) (2026-05-14)


### Bug Fixes

* **deps:** bump hyperi-rustlib to >=2.7.1 ([fe1e527](https://github.com/hyperi-io/dfe-transform-vrl/commit/fe1e5276eae6e185198df19f5605967493e0f6b3))
* **release:** force patch bump v1.1.3 ([95b2d17](https://github.com/hyperi-io/dfe-transform-vrl/commit/95b2d17c1aefdcb181522f38ab0ea2cafdcdf1fc))

## [1.1.2](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.1...v1.1.2) (2026-05-07)


### Bug Fixes

* **cli:** align test with flatten StandardCommand semantics ([c00a0c3](https://github.com/hyperi-io/dfe-transform-vrl/commit/c00a0c300bfa5ed55fb2dd4fc9fef26217050e92))
* **cli:** flatten StandardCommand for generate-artefacts + metrics-manifest ([4d59214](https://github.com/hyperi-io/dfe-transform-vrl/commit/4d59214126bd394fb7740892efaeed2ebaaa90de))
* **cli:** replace wildcard arm with explicit Standard variant ([183dee5](https://github.com/hyperi-io/dfe-transform-vrl/commit/183dee5c58ae784f12553d82191e0d17208bac74))
* **deployment:** wire DfeApp::deployment_contract trait hook + bump rustlib to >=2.7.0 ([2886d81](https://github.com/hyperi-io/dfe-transform-vrl/commit/2886d81fd0cce57cca4a2bd6913c03a10e272813))
* **deploy:** regenerate Dockerfile with Ubuntu 24.04 userdel fix ([8959071](https://github.com/hyperi-io/dfe-transform-vrl/commit/895907175d87108c59e1fd938f74cf9a56561f56))
* **deps:** track rustlib 2.6.1 (cli→cli-service, worker→worker-pool) ([ef82f99](https://github.com/hyperi-io/dfe-transform-vrl/commit/ef82f99aa549f6cef995dc986e1b5f0646b16c4d))
* **release:** force patch bump v1.1.2 ([0c39c92](https://github.com/hyperi-io/dfe-transform-vrl/commit/0c39c925759b3418ef7529a3a4afc0dd344d1a3e))
* **release:** retrigger publish under hyperi-ci v2.1.6 ([e53121f](https://github.com/hyperi-io/dfe-transform-vrl/commit/e53121f7961e8ab59e022097b03c78b46233e5e3))

## [1.1.1](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.1.0...v1.1.1) (2026-04-29)


### Bug Fixes

* **pgo-workload:** use high ports (19000/19090) to avoid runner pod conflict ([0259d4c](https://github.com/hyperi-io/dfe-transform-vrl/commit/0259d4c215c178e7220b52a98fa0e60369ecccf7))

# [1.1.0](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.3...v1.1.0) (2026-04-29)


### Bug Fixes

* demote missing_docs to allow until 90-item docs pass lands ([2c861e2](https://github.com/hyperi-io/dfe-transform-vrl/commit/2c861e278c58cda896623e7ce9bdc6636bcc10e3))
* **deps:** prune unused features — drops wasm-timer/instant chain ([15921c5](https://github.com/hyperi-io/dfe-transform-vrl/commit/15921c5f216ce5c2ddb12c0c2d6b3db551609ff3))
* **test:** mark all 5 e2e tests #[ignore] — were silently touching live Kafka in CI ([05b181c](https://github.com/hyperi-io/dfe-transform-vrl/commit/05b181c59198209ec5c0f332ecc3024362ca1bd6))
* wire jemalloc, flip publish-target=both, update deps, expand smoke ([99fa199](https://github.com/hyperi-io/dfe-transform-vrl/commit/99fa199b06ded8c09d913509e1d2582b10b1e2fd))


### Features

* tier 2 PGO+BOLT setup + small surfacing fixes ([8b4c6ad](https://github.com/hyperi-io/dfe-transform-vrl/commit/8b4c6ad78a748aaacf9d420b8c9e7699c55c924a))

## [1.0.3](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.2...v1.0.3) (2026-04-16)


### Bug Fixes

* migrate to single versioning, bump rustlib to >=2.5.4, fix pre-existing bugs ([e5562bf](https://github.com/hyperi-io/dfe-transform-vrl/commit/e5562bfa4b1174919a07dcec890820109d9cc299)), closes [#5](https://github.com/hyperi-io/dfe-transform-vrl/issues/5)

## [1.0.2](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.1...v1.0.2) (2026-04-03)


### Bug Fixes

* replace serde_json with sonic-rs for SIMD JSON deserialisation ([3dd21ca](https://github.com/hyperi-io/dfe-transform-vrl/commit/3dd21ca0826e21607f386649e66a7794d0681403))

## [1.0.1](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.0...v1.0.1) (2026-04-02)


### Bug Fixes

* add parallel VRL evaluation tests proving multi-thread execution ([bee0759](https://github.com/hyperi-io/dfe-transform-vrl/commit/bee0759454013e25373b5899ce79e44f081fb3a7))
* bump rustlib to >=2.4.3 and add debug/trace logging throughout pipeline ([f9c3892](https://github.com/hyperi-io/dfe-transform-vrl/commit/f9c3892f217cb4bcd2e9d0874019fd2b9d90c056))
* parallel deserialisation in VRL pipeline via process_batch ([c984693](https://github.com/hyperi-io/dfe-transform-vrl/commit/c984693ab8b8b4472e2769d87ac1c35a23027d8c))
* re-trigger release after tag cleanup ([7208417](https://github.com/hyperi-io/dfe-transform-vrl/commit/72084177fbeb79f6309874c0ca037275afa5e7a0))
* remove tracked target symlink — breaks CI runners ([a300d71](https://github.com/hyperi-io/dfe-transform-vrl/commit/a300d71dc3494dadfa3dabd9b3aff41123df4f23))
* update DfeMetrics::register() to pass &MetricsManager for manifest ([4c6e4c5](https://github.com/hyperi-io/dfe-transform-vrl/commit/4c6e4c5304a7476476512d36141a28e92889fbd3))
* update to rustlib v2.x ServiceRuntime + deployment contract fields ([2e64348](https://github.com/hyperi-io/dfe-transform-vrl/commit/2e64348d3a3889094c0964f9779a573731f28704))
* wire parallel VRL evaluation via AdaptiveWorkerPool ([506d5e9](https://github.com/hyperi-io/dfe-transform-vrl/commit/506d5e902df54ec4e0189a6781e04141a52c5cf4))

# 1.0.0 (2026-03-29)


### Bug Fixes

* add config registry registration and reload security logging ([abf2ecc](https://github.com/hyperi-io/dfe-transform-vrl/commit/abf2ecc21393e438c1c350bb889e2e2433262246))
* add dual-mode test infrastructure (remote/docker) [skip ci] ([fd5324f](https://github.com/hyperi-io/dfe-transform-vrl/commit/fd5324f37bb61ca5152dfa1605a7f1e22d1ee729))
* add Helm chart, KEDA, and integration tests [skip ci] ([703b119](https://github.com/hyperi-io/dfe-transform-vrl/commit/703b119137ed68235907577c51204da78fd578d2))
* add hot-reload via rustlib SharedConfig<HotConfig> [skip ci] ([8830c08](https://github.com/hyperi-io/dfe-transform-vrl/commit/8830c0871513227975866c1ffe23ea12ce284997))
* add KEDA contract, kafka and deployment unit tests [skip ci] ([95a0043](https://github.com/hyperi-io/dfe-transform-vrl/commit/95a00433d86151a58478f3be1e8e1f4668a073b5))
* add MemoryGuard backpressure and DfeSource topic naming [skip ci] ([aa5f1b1](https://github.com/hyperi-io/dfe-transform-vrl/commit/aa5f1b1ab1639847fd397af431cc816dbb145226))
* add VRL edge case tests, Transport trait, enrichment TODO [skip ci] ([7937bf3](https://github.com/hyperi-io/dfe-transform-vrl/commit/7937bf37548c6b529f3f52cbbf9feb4cc6c3b357))
* allow unwrap in test modules, fix clippy lints ([995270f](https://github.com/hyperi-io/dfe-transform-vrl/commit/995270fb06f9cf9596044cabbdf419d4aca059da))
* bump dependency floors to latest versions [skip ci] ([75ca93a](https://github.com/hyperi-io/dfe-transform-vrl/commit/75ca93aa6d91dbb6582cb7567ebfb85a6a30c930))
* bump hyperi-rustlib to >=1.16.7 ([42d9ffa](https://github.com/hyperi-io/dfe-transform-vrl/commit/42d9ffa1ae3d5327d2e63faa2833ef85e3876c7a))
* bump rustlib 1.16.6, wire DfeMetrics pipeline_ready/scaling/readiness [skip ci] ([a3e9616](https://github.com/hyperi-io/dfe-transform-vrl/commit/a3e9616169130744d279f916cd5a4e7e2b6ad8cc))
* clippy clean, add profiling profile, fix deny.toml [skip ci] ([9ea26f9](https://github.com/hyperi-io/dfe-transform-vrl/commit/9ea26f9a7b83c8c23de03817104a7dd6e8091bbe))
* enrichment v2 — multi-source FxHashMap engine with ArcSwap refresh ([c3a250f](https://github.com/hyperi-io/dfe-transform-vrl/commit/c3a250f0d2ed9ef587ae2b6e11f8305ac6a334dd))
* implement MVP — VRL engine, pipeline, health, metrics [skip ci] ([8abdad8](https://github.com/hyperi-io/dfe-transform-vrl/commit/8abdad8025711b68aeae25a8f8a3c09a9c28574f))
* implement VRL engine, kafka layer, pipeline, and observability [skip ci] ([400556f](https://github.com/hyperi-io/dfe-transform-vrl/commit/400556ff9db5474ab663a47ae285fd79db67fe9e))
* inline Renovate config (preset resolution broken) ([caeea51](https://github.com/hyperi-io/dfe-transform-vrl/commit/caeea51913d60cc26ef103426ec636e23d25d530))
* migrate semantic-release to single-versioning on main ([682fe48](https://github.com/hyperi-io/dfe-transform-vrl/commit/682fe487b54a2190e3c730316bb168843660c0fe))
* migrate to DFE metrics standard with rustlib 1.18.0 ([3f0c696](https://github.com/hyperi-io/dfe-transform-vrl/commit/3f0c696ec841b3fa02d5e92da184342174202adb))
* migrate to hyperi-ci, remove legacy ci submodule [skip ci] ([a59ce03](https://github.com/hyperi-io/dfe-transform-vrl/commit/a59ce031dd092150e43c5c35dfed71738ccc5a8b))
* patch 3 security vulnerabilities in transitive deps ([ef3b81a](https://github.com/hyperi-io/dfe-transform-vrl/commit/ef3b81ae256cac6f6f01b1ccc52a809c3c25eb05))
* remove MSRV cap, build against latest stable [skip ci] ([aeba197](https://github.com/hyperi-io/dfe-transform-vrl/commit/aeba1978b8c8b4a8670ea94959ac8f1795b1308f))
* remove skip-ci blanket, CI is live via hyperi-ci ([4b39b44](https://github.com/hyperi-io/dfe-transform-vrl/commit/4b39b446ef962266299a99121193a718181517eb))
* restructure tests per HyperI testing standards ([a492a02](https://github.com/hyperi-io/dfe-transform-vrl/commit/a492a0237b26fc5553d226888942cd4e36e6ea5a))
* review fixes — SIGTERM, batch timeout, abort metrics, nested keys [skip ci] ([b55fcdd](https://github.com/hyperi-io/dfe-transform-vrl/commit/b55fcdd9a78bc1f5e0c8456fb59d82a0018ab9fd))
* review remediation — CSV parsing, password masking, cargo-deny, Transport traits ([3be2333](https://github.com/hyperi-io/dfe-transform-vrl/commit/3be2333de244c37d5f7c4ef1235c805f682b7a36))
* rustlib 1.16.3 remediation — ApplyFlatEnv, DfeMetrics, security, log spam [skip ci] ([0fad58c](https://github.com/hyperi-io/dfe-transform-vrl/commit/0fad58c1f1b744cf915a7276f38b0658cbfb449b))
* scaffold dfe-transform-vrl project [skip ci] ([ee171a5](https://github.com/hyperi-io/dfe-transform-vrl/commit/ee171a5e54c62c07185ebd60dbf38c74d26a7fec))
* set rust-version = 1.94, forward MSRV policy [skip ci] ([6626a43](https://github.com/hyperi-io/dfe-transform-vrl/commit/6626a436756cae6f3f2357c6b14f7ed1502a25ce))
* wire ConfigReloader and bump rustlib to 1.19.6 ([9ad9104](https://github.com/hyperi-io/dfe-transform-vrl/commit/9ad9104e6681889c5f6445e9b59770c1a0f077ce))


### Features

* add VRL enrichment tables with CSV/JSON loading and custom functions [skip ci] ([956001e](https://github.com/hyperi-io/dfe-transform-vrl/commit/956001e95b7e19bf8fd2d4fedfd27ecab0980a1e))

# [1.0.0-dev.5](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.0-dev.4...v1.0.0-dev.5) (2026-03-25)


### Bug Fixes

* add config registry registration and reload security logging ([abf2ecc](https://github.com/hyperi-io/dfe-transform-vrl/commit/abf2ecc21393e438c1c350bb889e2e2433262246))
* allow unwrap in test modules, fix clippy lints ([995270f](https://github.com/hyperi-io/dfe-transform-vrl/commit/995270fb06f9cf9596044cabbdf419d4aca059da))
* restructure tests per HyperI testing standards ([a492a02](https://github.com/hyperi-io/dfe-transform-vrl/commit/a492a0237b26fc5553d226888942cd4e36e6ea5a))
* wire ConfigReloader and bump rustlib to 1.19.6 ([9ad9104](https://github.com/hyperi-io/dfe-transform-vrl/commit/9ad9104e6681889c5f6445e9b59770c1a0f077ce))

# [1.0.0-dev.4](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.0-dev.3...v1.0.0-dev.4) (2026-03-22)


### Bug Fixes

* inline Renovate config (preset resolution broken) ([caeea51](https://github.com/hyperi-io/dfe-transform-vrl/commit/caeea51913d60cc26ef103426ec636e23d25d530))

# [1.0.0-dev.3](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.0-dev.2...v1.0.0-dev.3) (2026-03-21)


### Bug Fixes

* patch 3 security vulnerabilities in transitive deps ([ef3b81a](https://github.com/hyperi-io/dfe-transform-vrl/commit/ef3b81ae256cac6f6f01b1ccc52a809c3c25eb05))

# [1.0.0-dev.2](https://github.com/hyperi-io/dfe-transform-vrl/compare/v1.0.0-dev.1...v1.0.0-dev.2) (2026-03-20)


### Bug Fixes

* migrate to DFE metrics standard with rustlib 1.18.0 ([3f0c696](https://github.com/hyperi-io/dfe-transform-vrl/commit/3f0c696ec841b3fa02d5e92da184342174202adb))

# 1.0.0-dev.1 (2026-03-20)


### Bug Fixes

* add dual-mode test infrastructure (remote/docker) [skip ci] ([fd5324f](https://github.com/hyperi-io/dfe-transform-vrl/commit/fd5324f37bb61ca5152dfa1605a7f1e22d1ee729))
* add Helm chart, KEDA, and integration tests [skip ci] ([703b119](https://github.com/hyperi-io/dfe-transform-vrl/commit/703b119137ed68235907577c51204da78fd578d2))
* add hot-reload via rustlib SharedConfig<HotConfig> [skip ci] ([8830c08](https://github.com/hyperi-io/dfe-transform-vrl/commit/8830c0871513227975866c1ffe23ea12ce284997))
* add KEDA contract, kafka and deployment unit tests [skip ci] ([95a0043](https://github.com/hyperi-io/dfe-transform-vrl/commit/95a00433d86151a58478f3be1e8e1f4668a073b5))
* add MemoryGuard backpressure and DfeSource topic naming [skip ci] ([aa5f1b1](https://github.com/hyperi-io/dfe-transform-vrl/commit/aa5f1b1ab1639847fd397af431cc816dbb145226))
* add VRL edge case tests, Transport trait, enrichment TODO [skip ci] ([7937bf3](https://github.com/hyperi-io/dfe-transform-vrl/commit/7937bf37548c6b529f3f52cbbf9feb4cc6c3b357))
* bump dependency floors to latest versions [skip ci] ([75ca93a](https://github.com/hyperi-io/dfe-transform-vrl/commit/75ca93aa6d91dbb6582cb7567ebfb85a6a30c930))
* bump hyperi-rustlib to >=1.16.7 ([42d9ffa](https://github.com/hyperi-io/dfe-transform-vrl/commit/42d9ffa1ae3d5327d2e63faa2833ef85e3876c7a))
* bump rustlib 1.16.6, wire DfeMetrics pipeline_ready/scaling/readiness [skip ci] ([a3e9616](https://github.com/hyperi-io/dfe-transform-vrl/commit/a3e9616169130744d279f916cd5a4e7e2b6ad8cc))
* clippy clean, add profiling profile, fix deny.toml [skip ci] ([9ea26f9](https://github.com/hyperi-io/dfe-transform-vrl/commit/9ea26f9a7b83c8c23de03817104a7dd6e8091bbe))
* implement MVP — VRL engine, pipeline, health, metrics [skip ci] ([8abdad8](https://github.com/hyperi-io/dfe-transform-vrl/commit/8abdad8025711b68aeae25a8f8a3c09a9c28574f))
* implement VRL engine, kafka layer, pipeline, and observability [skip ci] ([400556f](https://github.com/hyperi-io/dfe-transform-vrl/commit/400556ff9db5474ab663a47ae285fd79db67fe9e))
* migrate to hyperi-ci, remove legacy ci submodule [skip ci] ([a59ce03](https://github.com/hyperi-io/dfe-transform-vrl/commit/a59ce031dd092150e43c5c35dfed71738ccc5a8b))
* remove MSRV cap, build against latest stable [skip ci] ([aeba197](https://github.com/hyperi-io/dfe-transform-vrl/commit/aeba1978b8c8b4a8670ea94959ac8f1795b1308f))
* remove skip-ci blanket, CI is live via hyperi-ci ([4b39b44](https://github.com/hyperi-io/dfe-transform-vrl/commit/4b39b446ef962266299a99121193a718181517eb))
* review fixes — SIGTERM, batch timeout, abort metrics, nested keys [skip ci] ([b55fcdd](https://github.com/hyperi-io/dfe-transform-vrl/commit/b55fcdd9a78bc1f5e0c8456fb59d82a0018ab9fd))
* rustlib 1.16.3 remediation — ApplyFlatEnv, DfeMetrics, security, log spam [skip ci] ([0fad58c](https://github.com/hyperi-io/dfe-transform-vrl/commit/0fad58c1f1b744cf915a7276f38b0658cbfb449b))
* scaffold dfe-transform-vrl project [skip ci] ([ee171a5](https://github.com/hyperi-io/dfe-transform-vrl/commit/ee171a5e54c62c07185ebd60dbf38c74d26a7fec))
* set rust-version = 1.94, forward MSRV policy [skip ci] ([6626a43](https://github.com/hyperi-io/dfe-transform-vrl/commit/6626a436756cae6f3f2357c6b14f7ed1502a25ce))


### Features

* add VRL enrichment tables with CSV/JSON loading and custom functions [skip ci] ([956001e](https://github.com/hyperi-io/dfe-transform-vrl/commit/956001e95b7e19bf8fd2d4fedfd27ecab0980a1e))
