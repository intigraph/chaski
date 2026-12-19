# Changelog

## [0.22.0](https://github.com/intigraph/chaski/compare/v0.21.1...v0.22.0) (2026-12-19)


### Features

* **adapters:** opt-in triage hints for overdue unacknowledged alerts ([#166](https://github.com/intigraph/chaski/issues/166)) ([7a91e11](https://github.com/intigraph/chaski/commit/7a91e11fdc1c827a473a427d0225cc4dd67c9735))
* **changes:** add an init-only mode that creates an absent change inbox at the head ([#171](https://github.com/intigraph/chaski/issues/171)) ([78a97e1](https://github.com/intigraph/chaski/commit/78a97e19416d2754212541f142bed0f53c397bb7))
* **config:** verify linked graph firing transactions and document cutover ([#190](https://github.com/intigraph/chaski/issues/190)) ([7e32dca](https://github.com/intigraph/chaski/commit/7e32dcaddda911d982e71fc1bd47049f2ca841de))
* **github:** deliver the issue inbox through Alertmanager ([#162](https://github.com/intigraph/chaski/issues/162)) ([d2eeab3](https://github.com/intigraph/chaski/commit/d2eeab3e6141f1846d51be52da46b31f2e2c89d9))
* **governance:** present replay evidence before acknowledging a definition ([#186](https://github.com/intigraph/chaski/issues/186)) ([2655942](https://github.com/intigraph/chaski/commit/2655942d09984ff81cf2a2f246bcfe2f3a142c9e))
* **lifecycle:** close tracked work on verified pull request merges ([5aa797e](https://github.com/intigraph/chaski/commit/5aa797eaa5811794a313df0bc1560dd1cca803c6))
* **lifecycle:** isolate merge receipts and document tracker closure ([2052b51](https://github.com/intigraph/chaski/commit/2052b5193464a05dde7be88ad999424b15496270))
* **lifecycle:** isolate merge receipts and document tracker closure ([4a16d6e](https://github.com/intigraph/chaski/commit/4a16d6ea543b838000cc3a1802c4840adf7fbf20))
* **lifecycle:** observe recent merges on both forges before draining receipts ([#197](https://github.com/intigraph/chaski/issues/197)) ([398db3f](https://github.com/intigraph/chaski/commit/398db3fcb6b32439f5d81e14601d2eac6fa0320f))
* **pr-lifecycle:** give every open PR one next action through a state backstop ([#167](https://github.com/intigraph/chaski/issues/167)) ([95b2868](https://github.com/intigraph/chaski/commit/95b28685a440ff1ba88821cf3162dd2ccf24377d))
* **pr-lifecycle:** offer a bounded finisher task for stale drafts ([#180](https://github.com/intigraph/chaski/issues/180)) ([9cf61e3](https://github.com/intigraph/chaski/commit/9cf61e372b1865740c03b7847dd867cba4822178))
* **pr-lifecycle:** recruit the pr-risk merge lane for completely green Forgejo heads ([#173](https://github.com/intigraph/chaski/issues/173)) ([aed75ab](https://github.com/intigraph/chaski/commit/aed75ab14fded30e6862f2c2fcef7c78ae64883e))
* **pr-lifecycle:** route repeated change requests and comments to the owning lead ([#184](https://github.com/intigraph/chaski/issues/184)) ([40389e4](https://github.com/intigraph/chaski/commit/40389e4a6dd8298f6fca384df920767d961bfabe))
* **reactions:** recruit a revert job on verified default-branch CI red ([#169](https://github.com/intigraph/chaski/issues/169)) ([cf6bc5b](https://github.com/intigraph/chaski/commit/cf6bc5b0d7f9f9839d951c994bbaf408416e0d6c))
* **reactor:** preserve stale work decisions across retries and isolate paging routes ([#198](https://github.com/intigraph/chaski/issues/198)) ([dfca095](https://github.com/intigraph/chaski/commit/dfca0956379f317bb252946e00e41ea9d3d1394b))
* **sinks:** call a declared Camayoc command with bound event fields ([c9eeace](https://github.com/intigraph/chaski/commit/c9eeace5b4300021158da69baee5b3e75e80e37e))
* **sinks:** call a declared Camayoc command with bound event fields ([#174](https://github.com/intigraph/chaski/issues/174)) ([abd215e](https://github.com/intigraph/chaski/commit/abd215e49010abcfbeef85b9fca9fedfe78f684c))
* **stale-work:** produce forge observations and conditional expiry facts ([#199](https://github.com/intigraph/chaski/issues/199)) ([1428789](https://github.com/intigraph/chaski/commit/14287892e1bdbd4a0499baec85a1bd3f82c5c92f))


### Bug Fixes

* **budget:** defer feed only for the oldest floor turn and bound the floor share exactly ([#182](https://github.com/intigraph/chaski/issues/182)) ([d88363e](https://github.com/intigraph/chaski/commit/d88363e78324285509a1b9f410e35bf330d2df29))
* **budget:** keep an admission floor for change emitters while reconcile drains ([#181](https://github.com/intigraph/chaski/issues/181)) ([6e09b60](https://github.com/intigraph/chaski/commit/6e09b60ba1b0fa4faf2af7ed1266c2268212ab27))
* **config:** anonymize deployment details and validate the register in CI ([#179](https://github.com/intigraph/chaski/issues/179)) ([4513e4f](https://github.com/intigraph/chaski/commit/4513e4f537d2d4d3b0023fdf3371d3eb80d75636))
* **emitters:** suspend one emitter whose --describe fails instead of exiting ([#177](https://github.com/intigraph/chaski/issues/177)) ([9c7ca8f](https://github.com/intigraph/chaski/commit/9c7ca8f8618a4b9ad46a7361811c697bdbe984d6))
* **github-routes:** bound and attribute Quipu reads, back off on UNKNOWN ([0567876](https://github.com/intigraph/chaski/commit/0567876a21869086be643fbb36f5cba089e29378))
* **github-routes:** bound and attribute Quipu reads, back off on UNKNOWN ([558a0d4](https://github.com/intigraph/chaski/commit/558a0d43da8b26331e3bcfcdd8267cf57deb5a81))
* **github:** per-issue items prefer the opening on a timestamp tie ([#164](https://github.com/intigraph/chaski/issues/164)) ([103784b](https://github.com/intigraph/chaski/commit/103784bfae46096da6c0fcd60a6a2a1be4278e61))
* **github:** scope routing lookups and narrow red-check snapshots ([87a0e0b](https://github.com/intigraph/chaski/commit/87a0e0bc701e83a35b4b5d6f9c74b1ade1ad6891))
* **github:** scope routing lookups and narrow red-check snapshots ([3832474](https://github.com/intigraph/chaski/commit/38324748df604e0ee5a56dcfecf0299b7f4fbcec))
* **knowledge:** refresh the installation reference source witness ([#172](https://github.com/intigraph/chaski/issues/172)) ([c90c174](https://github.com/intigraph/chaski/commit/c90c174ad089d7c9608008459f743898a15c0809))
* **lifecycle:** rotate bounded Forgejo reads and reconcile repeated rows ([#203](https://github.com/intigraph/chaski/issues/203)) ([77e39f8](https://github.com/intigraph/chaski/commit/77e39f827ced11c4b3be3f15d79f0bebcc2fe03f))
* **pr-lifecycle:** a failing required status recruits a fix even when a same-name check passed ([#165](https://github.com/intigraph/chaski/issues/165)) ([b7b128e](https://github.com/intigraph/chaski/commit/b7b128ecdf2b8306096c2af85886a275768d805c))
* **pr-lifecycle:** recheck inactivity before dispatching unbound triage ([#192](https://github.com/intigraph/chaski/issues/192)) ([5506b63](https://github.com/intigraph/chaski/commit/5506b631385ba652d1c1302049bf3b5e60140c3c))
* **pr-lifecycle:** refuse backstop dispatch on incomplete evidence ([#168](https://github.com/intigraph/chaski/issues/168)) ([271cc59](https://github.com/intigraph/chaski/commit/271cc597ecff44cd703e36be2d39d5770f9c7355))
* read Forgejo issue comments once per PR (aegis-fh6.21) ([#176](https://github.com/intigraph/chaski/issues/176)) ([cd7de3d](https://github.com/intigraph/chaski/commit/cd7de3d14c1da72ea77615a9005790f39d5d7d26))
* **ready-work:** accept successful sd timing and freshness diagnostics ([#196](https://github.com/intigraph/chaski/issues/196)) ([c061868](https://github.com/intigraph/chaski/commit/c06186889cad778423b88f931b4f744d7c3f2284))
* **ready-work:** filter reported tasks with the drain predicate ([c5cd4c2](https://github.com/intigraph/chaski/commit/c5cd4c20cbcf00d2b94d78c22d44daf6cc9bc820))
* **ready-work:** isolate incomplete report history by item ([c426daa](https://github.com/intigraph/chaski/commit/c426daa2e7916520d44828ce9c514bb14cfc987b))
* **ready-work:** isolate incomplete report history by item ([d23ef82](https://github.com/intigraph/chaski/commit/d23ef822d0359af12917517be0136bedf6e591ce))
* **ready-work:** require a repository and evidence of a stopped owner for assigned tasks ([7cb5609](https://github.com/intigraph/chaski/commit/7cb5609666dd0cbcf78d70423c318fa338a5c310))
* **ready-work:** require a repository and evidence of a stopped owner for assigned tasks ([8e78be6](https://github.com/intigraph/chaski/commit/8e78be64d5eaaaebf69cb12803fddd902d97b0f4))
* **reconcile:** leave time for refill and queued drain work ([#185](https://github.com/intigraph/chaski/issues/185)) ([1aaa406](https://github.com/intigraph/chaski/commit/1aaa406d8ef69c0f88c2fdea1403eba6e0e8cbf8))
* **sinks:** pin cy at configuration load and deduplicate by event identity ([2ae34c8](https://github.com/intigraph/chaski/commit/2ae34c8159aef23d3148982dc96a9737c7cf0383))
* **sinks:** pin cy at configuration load and deduplicate by event identity ([84f82ef](https://github.com/intigraph/chaski/commit/84f82ef0296c701af546bc9be18da19a37763265))
* **stale-blocker:** exclude icebox items before emitting recruitment events ([#183](https://github.com/intigraph/chaski/issues/183)) ([e3eeef2](https://github.com/intigraph/chaski/commit/e3eeef2abc845ef36b8a63dafb0679bf32a2bffc))


### Documentation

* **config:** verify option coverage and clarify host state ownership ([#178](https://github.com/intigraph/chaski/issues/178)) ([661ed51](https://github.com/intigraph/chaski/commit/661ed51d0afaa7ed256b8ef76212d991ea51e55d))
* **github-routes:** register Quipu timeout and operation options ([c82c74d](https://github.com/intigraph/chaski/commit/c82c74d6de7ce7d74c178e4c86cfb2b5c4e9bb90))

## [0.21.1](https://github.com/intigraph/chaski/compare/v0.21.0...v0.21.1) (2026-12-13)


### Bug Fixes

* **pendant:** publish no aliases and no operational directive ([#160](https://github.com/intigraph/chaski/issues/160)) ([62a1ec3](https://github.com/intigraph/chaski/commit/62a1ec3b8f7cb1a103bd27c57fab154b36e48572))

## [0.21.0](https://github.com/intigraph/chaski/compare/v0.20.1...v0.21.0) (2026-12-13)


### Features

* **pr-lifecycle:** budget workflow reads and share remaining quota with drains ([#157](https://github.com/intigraph/chaski/issues/157)) ([046a446](https://github.com/intigraph/chaski/commit/046a4461c75a628b1a2d6e35b259291e5440f1f1))

## [0.20.1](https://github.com/intigraph/chaski/compare/v0.20.0...v0.20.1) (2026-12-13)


### Bug Fixes

* **pr-lifecycle:** recruit nothing for a head in the merge queue ([#151](https://github.com/intigraph/chaski/issues/151)) ([c898315](https://github.com/intigraph/chaski/commit/c898315bbbc653fb6903bf65cacb37d848159b67))

## [0.20.0](https://github.com/intigraph/chaski/compare/v0.19.0...v0.20.0) (2026-12-13)


### Features

* **github:** show rate-limited merge notices on a configured display ([#152](https://github.com/intigraph/chaski/issues/152)) ([07c6f97](https://github.com/intigraph/chaski/commit/07c6f976a7d509a91da5ee387149bb1c645f2231))

## [0.19.0](https://github.com/intigraph/chaski/compare/v0.18.0...v0.19.0) (2026-12-13)


### Features

* **emitter:** separate daily directive backlog from observed lapses ([#150](https://github.com/intigraph/chaski/issues/150)) ([2b372a9](https://github.com/intigraph/chaski/commit/2b372a94c6f2410bf5c600a84c7a9627df304bdb))

## [0.18.0](https://github.com/intigraph/chaski/compare/v0.17.2...v0.18.0) (2026-12-13)


### Features

* **github:** notify the administrator of new issues on our repos ([#148](https://github.com/intigraph/chaski/issues/148)) ([510e75c](https://github.com/intigraph/chaski/commit/510e75c76af2ceb75e19c738c23aae39e6edb5b1))


### Bug Fixes

* **reconcile:** protect overdue adapter calls from competing refills ([c6379dd](https://github.com/intigraph/chaski/commit/c6379ddee13db04f23a3fedc9831f1ff827c7316))
* **reconcile:** protect overdue adapter calls under sustained load ([0db94de](https://github.com/intigraph/chaski/commit/0db94dea8a976e1b80531fa4ee8bc06fd0b23fad))

## [0.17.2](https://github.com/intigraph/chaski/compare/v0.17.1...v0.17.2) (2026-12-13)


### Bug Fixes

* **reconcile:** bound retries after a multi-item request cap refusal ([b320364](https://github.com/intigraph/chaski/commit/b32036430b282129dbba043d487428f25ea4499c))
* **reconcile:** bound the retry to the refused evaluation prefix ([afd4c89](https://github.com/intigraph/chaski/commit/afd4c89439c85c1db541fd5236ccaf9e3852337e))
* **reconcile:** limit growth after an unusually cheap probe ([d01b91d](https://github.com/intigraph/chaski/commit/d01b91de93412448a285f5d667ae8cbd19c645f8))

## [0.17.1](https://github.com/intigraph/chaski/compare/v0.17.0...v0.17.1) (2026-12-12)


### Bug Fixes

* **pr-lifecycle:** a held PR recruits no ci-red fix task ([#142](https://github.com/intigraph/chaski/issues/142)) ([fa79530](https://github.com/intigraph/chaski/commit/fa79530a639e0084977be610e047de0c7b6da964))

## [0.17.0](https://github.com/intigraph/chaski/compare/v0.16.2...v0.17.0) (2026-12-12)


### Features

* **adapters:** emit one chase task per stale work blocker revision ([#143](https://github.com/intigraph/chaski/issues/143)) ([66bf587](https://github.com/intigraph/chaski/commit/66bf58724e56a1215d53aceb6bd65f1c75fa2e31))
* **adapters:** emit ready task events by item revision ([#140](https://github.com/intigraph/chaski/issues/140)) ([4277153](https://github.com/intigraph/chaski/commit/42771530b3574b0cfd3c2773bd1bd1d8acc18878))

## [0.16.2](https://github.com/intigraph/chaski/compare/v0.16.1...v0.16.2) (2026-12-10)


### Bug Fixes

* **quipu:** declare reconciliation for rule evaluation reads ([7c9aea2](https://github.com/intigraph/chaski/commit/7c9aea26da05e0a6b3911dba50e4d02800623b10))
* **quipu:** declare reconciliation for rule evaluation reads ([2e480d6](https://github.com/intigraph/chaski/commit/2e480d698bb0e70e7fcfe7b4f70ac24f2cf350b0))
* **sink:** declare exact firing readback operations ([#138](https://github.com/intigraph/chaski/issues/138)) ([336920b](https://github.com/intigraph/chaski/commit/336920b29d123ea14b0298ee440fca7916a95f7d))

## [0.16.1](https://github.com/intigraph/chaski/compare/v0.16.0...v0.16.1) (2026-12-10)


### Bug Fixes

* suppress scheduled events beyond pinned lateness window ([#133](https://github.com/intigraph/chaski/issues/133)) ([1f8ca55](https://github.com/intigraph/chaski/commit/1f8ca55f6ee803a0f0da6e977ad43af736fc3cb7))

## [0.16.0](https://github.com/intigraph/chaski/compare/v0.15.0...v0.16.0) (2026-12-08)


### Features

* **schedule:** load Quipu-declared scheduled jobs in the run loop (default off) ([#130](https://github.com/intigraph/chaski/issues/130)) ([4a147a3](https://github.com/intigraph/chaski/commit/4a147a3fbce6f9c7bfd97c0a4458fd48b598554d))

## [0.15.0](https://github.com/intigraph/chaski/compare/v0.14.0...v0.15.0) (2026-12-08)


### Features

* **scheduled:** declare a scheduled job as one Quipu node and fire it through Shuttle (default off) ([#128](https://github.com/intigraph/chaski/issues/128)) ([1c09973](https://github.com/intigraph/chaski/commit/1c09973bfc258c91fb963a857d9133a336700137))

## [0.14.0](https://github.com/intigraph/chaski/compare/v0.13.1...v0.14.0) (2026-12-08)


### Features

* **reactions:** load digest-pinned Reactions from Quipu and recruit through Shuttle (default off) ([#126](https://github.com/intigraph/chaski/issues/126)) ([411ac27](https://github.com/intigraph/chaski/commit/411ac27f59f23f3093519161ba2736bc2cd11100))

## [0.13.1](https://github.com/intigraph/chaski/compare/v0.13.0...v0.13.1) (2026-12-05)


### Bug Fixes

* **lifecycle:** recruit exact-head review for workflow changes ([#123](https://github.com/intigraph/chaski/issues/123)) ([0671f26](https://github.com/intigraph/chaski/commit/0671f262fee63f471c2a68824ee1f626fea19e9c))

## [0.13.0](https://github.com/intigraph/chaski/compare/v0.12.0...v0.13.0) (2026-12-05)


### Features

* **routing:** recruit pinned tasks for required workflow failures ([#121](https://github.com/intigraph/chaski/issues/121)) ([e2d7a5e](https://github.com/intigraph/chaski/commit/e2d7a5ec76d2d046c200af518c487f9606d9eb41))

## [0.12.0](https://github.com/intigraph/chaski/compare/v0.11.0...v0.12.0) (2026-12-03)


### Features

* **pr-lifecycle:** read Forgejo pull request lifecycle state ([#119](https://github.com/intigraph/chaski/issues/119)) ([757fd2d](https://github.com/intigraph/chaski/commit/757fd2dc076610400b7bf70c77bdb3d16dc209ec))

## [0.11.0](https://github.com/intigraph/chaski/compare/v0.10.0...v0.11.0) (2026-12-03)


### Features

* **emitter:** reviewed expiry of stale attempted/bound scheduled firings (aegis-se8) ([3de7655](https://github.com/intigraph/chaski/commit/3de76551e199ea0e216e9ac5e15a60f2c8fd8a16))
* **emitter:** reviewed expiry of stale attempted/bound scheduled firings (aegis-se8) ([c03ae80](https://github.com/intigraph/chaski/commit/c03ae809663e11a62c504bcabafbeacdbfa7f703))
* **github-notify:** push outside public-repo activity to ntfy once; crew/bot to digest (aegis-za4f.7) ([#95](https://github.com/intigraph/chaski/issues/95)) ([f8b6d74](https://github.com/intigraph/chaski/commit/f8b6d74965f14834e24eb69fda528c47f81e1668))
* **github-watch:** one draft job per unanswered outside thread (aegis-za4f.7) ([#103](https://github.com/intigraph/chaski/issues/103)) ([eaf53ed](https://github.com/intigraph/chaski/commit/eaf53ed3e3292a685a5ec12b40e81ff163915f92))
* **github-work:** record event-to-spawn latency on dispatch; test the real st spawner (aegis-dja) ([e018096](https://github.com/intigraph/chaski/commit/e018096c3af11d61314cd9abfa25034d51555a02))
* **github-work:** record event-to-spawn latency; test the real st spawner (aegis-dja) ([f87f7f4](https://github.com/intigraph/chaski/commit/f87f7f47a8e00ffbe9e2ec0cecf48b4a44c9b389))
* **main-red:** recruit one triage task per red default-branch sha; remove the stub spawner (aegis-dja) ([#101](https://github.com/intigraph/chaski/issues/101)) ([769665d](https://github.com/intigraph/chaski/commit/769665d290fffcbd8bcf3bacfa32955a5eef6eb1))
* **pr-lifecycle:** recruit review/fix/merge jobs from PR state (aegis-za4f.21) ([170e835](https://github.com/intigraph/chaski/commit/170e8358eddd0b76eedb126e10c4d878fe971ce5))
* **pr-lifecycle:** recruit review/fix/merge jobs from PR state (aegis-za4f.21) ([b6c2aac](https://github.com/intigraph/chaski/commit/b6c2aacc48835349ae5d85cf7109111d97969ca3))


### Bug Fixes

* **adapter:** persist cost floors and stop impossible cap retries ([#112](https://github.com/intigraph/chaski/issues/112)) ([878957d](https://github.com/intigraph/chaski/commit/878957d072dc21b4d28f0bc659d093b9587d4fb8))
* **adapter:** redact complete quoted secret values ([#113](https://github.com/intigraph/chaski/issues/113)) ([bb20b67](https://github.com/intigraph/chaski/commit/bb20b67ce5b16ecbfaf167cd9259632fcfc97388))
* **adapters:** bound capture before stderr redaction ([#114](https://github.com/intigraph/chaski/issues/114)) ([6a2e373](https://github.com/intigraph/chaski/commit/6a2e3730f4dee67793e1ec8861eb3d4bd9928a2c))
* **adapters:** keep a bounded, redacted stderr tail of failing adapter runs (aegis-ztja.1) ([#111](https://github.com/intigraph/chaski/issues/111)) ([9df0aaf](https://github.com/intigraph/chaski/commit/9df0aaf61324454135a7ea2c1628640dc9bd3cc2))
* **budget:** cap reservations at the attainable bucket; emitter starvation guard; count NotAdmitted (aegis-exe6.1) ([#104](https://github.com/intigraph/chaski/issues/104)) ([2d91113](https://github.com/intigraph/chaski/commit/2d91113ca848ad60af02e2acc3b14df02f1082c9))
* **budget:** reserve a measured one-item cost and wait; a transient failure can not strand a kind (aegis-exe6.2) ([#106](https://github.com/intigraph/chaski/issues/106)) ([683c506](https://github.com/intigraph/chaski/commit/683c5063b12de1b359dd96dc83cd1e2d754bd7b6))
* **main-red:** red_at is when the failed check completed, not when it started ([#102](https://github.com/intigraph/chaski/issues/102)) ([af7d57e](https://github.com/intigraph/chaski/commit/af7d57e5f7fec5864e2f2158beaf5fd5f4eb344c))
* **packaging:** ship reconcile.py, and fail the wheel smoke on any unshipped local import ([0b2da59](https://github.com/intigraph/chaski/commit/0b2da59108d03ec1bd6fb41ca4b9a92a99f4d2d5))
* **packaging:** ship reconcile.py, and fail the wheel smoke on any unshipped local import (aegis-d2q0) ([938f84f](https://github.com/intigraph/chaski/commit/938f84f651ded29d45e794558d7159a9af63dbd7))
* **pr-lifecycle:** a main sync keeps the verdict; no re-review when main moves (aegis-za4f.21) ([#108](https://github.com/intigraph/chaski/issues/108)) ([8837fb6](https://github.com/intigraph/chaski/commit/8837fb676857f2a03f63030ccfd462a279ef96ba))
* **pr-lifecycle:** add --version, report truncated PR lists and stalled PRs (aegis-za4f.21) ([fa3a023](https://github.com/intigraph/chaski/commit/fa3a0231f262d2b452af5d9644a80dd0ac242a2e))
* **pr-lifecycle:** hand approved pending CI to GitHub ([#109](https://github.com/intigraph/chaski/issues/109)) ([eac0a0f](https://github.com/intigraph/chaski/commit/eac0a0f924b7e089a84f614fd7480d9c597f48af))
* **pr-lifecycle:** only trusted GitHub input recruits jobs (aegis-za4f.21) ([23416f8](https://github.com/intigraph/chaski/commit/23416f819f6f448580a9cf651d7b038f7cc5fc2c))
* **reconcile:** complete catalogue passes independently per emitter ([#118](https://github.com/intigraph/chaski/issues/118)) ([212ebbf](https://github.com/intigraph/chaski/commit/212ebbf2ea9dea88d24c0d46e6acc50a60850ecf))
* **scheduled-expiry:** apply takes custody for a stream-mode consumer without a cursor file (aegis-se8) ([b69ecee](https://github.com/intigraph/chaski/commit/b69eceea90ae5746dd40b8cf71825bf431d64545))
* **scheduled-expiry:** apply takes custody for a stream-mode consumer without a cursor file (aegis-se8) ([2e3925b](https://github.com/intigraph/chaski/commit/2e3925b01c345090acf2e6c6aef679d3cd0c1336))
* **scheduled:** a delivery TTL keeps stale retries from starving the newest slot (aegis-se8) ([1c302e7](https://github.com/intigraph/chaski/commit/1c302e7956557b91079f1481474dd3322f6a2c91))
* **scheduled:** a delivery TTL keeps stale retries from starving the newest slot (aegis-se8) ([59bc168](https://github.com/intigraph/chaski/commit/59bc168ab1cbf375c1bf88c0ba91dd6f9fc947bb))
* **share:** surface the failing tool's stderr when a publish command fails ([#90](https://github.com/intigraph/chaski/issues/90)) ([692eb0c](https://github.com/intigraph/chaski/commit/692eb0cbf1f5eae739bdac8ce8a0e1100771048d))


### Reverts

* count route calls in the bounded reconcile share ([#89](https://github.com/intigraph/chaski/issues/89)) ([6ec9059](https://github.com/intigraph/chaski/commit/6ec905956723f3d16034e0e87cff08a58750e87a))
* count route calls in the bounded reconcile share ([#89](https://github.com/intigraph/chaski/issues/89)) ([e06ffa9](https://github.com/intigraph/chaski/commit/e06ffa998cc243ac53b3c8f2749d789a4653aef3))


### Documentation

* point the stack table at the intigraph organization ([#107](https://github.com/intigraph/chaski/issues/107)) ([201c965](https://github.com/intigraph/chaski/commit/201c9656b00d67a78e40d9a4916d9fc7bb5f1a90))

## [0.10.0](https://github.com/intigraph/chaski/compare/v0.9.0...v0.10.0) (2026-11-26)


### Features

* **reconcile:** expose discovery progress per emitter (aegis-p1u4) ([172220a](https://github.com/intigraph/chaski/commit/172220a752da26aed8c13b9fb28e347582e05363))
* **reconcile:** expose discovery progress per emitter (aegis-p1u4) ([38075d2](https://github.com/intigraph/chaski/commit/38075d29c121a402b0842c5087534072702c1594))


### Bug Fixes

* **incremental:** count route calls in the bounded reconcile share ([8694b95](https://github.com/intigraph/chaski/commit/8694b95658130a86ca7372d19fcf651d418f37da))
* **incremental:** count route calls in the bounded reconcile share (aegis-g68w.14) ([65a92df](https://github.com/intigraph/chaski/commit/65a92df28a1ed528f4243e936f105d220a3b4435))
* **incremental:** reserve by measured cost and give reconcile work a bounded share (aegis-g68w.14) ([4f4b86a](https://github.com/intigraph/chaski/commit/4f4b86af736b45239eda52f5e1d24106d7748dbc))
* **incremental:** reserve by measured cost and give reconcile work a bounded share (aegis-g68w.14) ([624b7e5](https://github.com/intigraph/chaski/commit/624b7e5b38852922c30d62b74790cfcc907f00bc))

## [0.9.0](https://github.com/intigraph/chaski/compare/v0.8.0...v0.9.0) (2026-11-25)


### Features

* **emitter:** one-time reviewed recovery scope migration (aegis-ssvr) ([73023bd](https://github.com/intigraph/chaski/commit/73023bdb57ef9d8070211592695ee2a01eb6c9bc))
* **emitter:** one-time reviewed recovery scope migration (aegis-ssvr) ([25b32f1](https://github.com/intigraph/chaski/commit/25b32f12f0e87f65ec101a07128397d97b6ed16b))
* **github-routes:** opt-in release-assets kind, one judgment per release ([#81](https://github.com/intigraph/chaski/issues/81)) ([571a179](https://github.com/intigraph/chaski/commit/571a1796d81ba2a166a5fafdb36362abd8b78fe1))


### Bug Fixes

* **emitter:** durable migration log opened before the transaction ([#85](https://github.com/intigraph/chaski/issues/85) review) ([571ca42](https://github.com/intigraph/chaski/commit/571ca42f102e045bb47b4c28d40fda5f2df3ce32))
* **github-routes:** refuse a release-assets backstop at or past the window ([#83](https://github.com/intigraph/chaski/issues/83)) ([a8ed818](https://github.com/intigraph/chaski/commit/a8ed818656bde64da05480956dd100d6e20b24da))
* **metrics:** report change lag as observed watermark minus cursor, never -1 ([4475e5a](https://github.com/intigraph/chaski/commit/4475e5ad95ff5332b2ce304f8565eb876a00509b))
* **metrics:** report change lag as observed watermark minus cursor, never -1 ([7fe8be8](https://github.com/intigraph/chaski/commit/7fe8be80f59e77e49d044efdf43a3f88be758f91))

## [0.8.0](https://github.com/intigraph/chaski/compare/v0.7.1...v0.8.0) (2026-11-22)


### Features

* **metrics:** expose adapter request cost and unknown accounting ([#78](https://github.com/intigraph/chaski/issues/78)) ([310ba13](https://github.com/intigraph/chaski/commit/310ba13445c61a6d53821f3ea4575a60b6e9651d))
* **outbox:** expire retained outbox firings with immutable receipts and delivery fences ([#72](https://github.com/intigraph/chaski/issues/72)) ([7a700bc](https://github.com/intigraph/chaski/commit/7a700bccd32a320cc88aa61bb4d0007dd3f0e0c9))
* **reconcile:** catch up after downtime without replay, under one request budget (C1) ([#77](https://github.com/intigraph/chaski/issues/77)) ([d238c52](https://github.com/intigraph/chaski/commit/d238c52e5810315cd74487b728f3bae756a77063))
* restrict GitHub routing to configured work kinds ([#80](https://github.com/intigraph/chaski/issues/80)) ([5d05834](https://github.com/intigraph/chaski/commit/5d058341b54a5c0da224610cdd9fd904346e9ac3))


### Bug Fixes

* **emitter:** bound the incremental drain and back off refused sink setup ([#76](https://github.com/intigraph/chaski/issues/76)) ([34390f9](https://github.com/intigraph/chaski/commit/34390f9c4a70919679c42b696d80a997f8ef8210))
* **graph:** select receiver-compatible writer vocabulary ([#79](https://github.com/intigraph/chaski/issues/79)) ([8673f3c](https://github.com/intigraph/chaski/commit/8673f3c840b5d00512785bc3622f45d40b74b644))

## [0.7.1](https://github.com/intigraph/chaski/compare/v0.7.0...v0.7.1) (2026-11-14)


### Bug Fixes

* use published vocabulary in graph writers and dual readers ([#71](https://github.com/intigraph/chaski/issues/71)) ([82cef2f](https://github.com/intigraph/chaski/commit/82cef2fe877d9aa7e3504382bf7a4cb0ed0b14a0))

## [0.7.0](https://github.com/intigraph/chaski/compare/v0.6.0...v0.7.0) (2026-11-13)


### Features

* **schedules:** project one declared UTC occurrence ([#73](https://github.com/intigraph/chaski/issues/73)) ([40d1122](https://github.com/intigraph/chaski/commit/40d112285c4d5fc092c301e82a40085723e6f78c))


### Bug Fixes

* **command-sink:** preserve bounded failure correlation records ([#69](https://github.com/intigraph/chaski/issues/69)) ([64e4845](https://github.com/intigraph/chaski/commit/64e484528d1b7f6955dbdff01e9d4e2c2a367464))

## [0.6.0](https://github.com/intigraph/chaski/compare/v0.5.0...v0.6.0) (2026-11-12)


### Features

* **github:** queue stale PR work for named crew ([#67](https://github.com/intigraph/chaski/issues/67)) ([1076f28](https://github.com/intigraph/chaski/commit/1076f28b3f0a8cc31b3fdf69556621633ab18a35))

## [0.5.0](https://github.com/intigraph/chaski/compare/v0.4.2...v0.5.0) (2026-11-09)


### Features

* **consumer:** add read-only source binding preflight ([#65](https://github.com/intigraph/chaski/issues/65)) ([1de946a](https://github.com/intigraph/chaski/commit/1de946ac7b2fa2873a010491a3af2bfe6f3bf4be))


### Bug Fixes

* **github:** normalize compact references before routing ([#63](https://github.com/intigraph/chaski/issues/63)) ([a65caf8](https://github.com/intigraph/chaski/commit/a65caf85b593818a05329df522817dab9362bb00))

## [0.4.2](https://github.com/intigraph/chaski/compare/v0.4.1...v0.4.2) (2026-11-06)


### Bug Fixes

* **cli:** expose read-only versions on helper commands ([#61](https://github.com/intigraph/chaski/issues/61)) ([5a091ef](https://github.com/intigraph/chaski/commit/5a091efc1b4d53acc6c8697b6b77e512265bec7e))

## [0.4.1](https://github.com/intigraph/chaski/compare/v0.4.0...v0.4.1) (2026-11-05)


### Bug Fixes

* **pendant:** preserve public policy and stable entity names ([#59](https://github.com/intigraph/chaski/issues/59)) ([200879e](https://github.com/intigraph/chaski/commit/200879e2bada02e5cb53516c2d4dae66f6f7ebe7))

## [0.4.0](https://github.com/intigraph/chaski/compare/v0.3.0...v0.4.0) (2026-11-05)


### Features

* ship repository-owned pointer pendants ([#34](https://github.com/intigraph/chaski/issues/34)) ([07e027f](https://github.com/intigraph/chaski/commit/07e027f4c76ca0b7defe7740a3eb9767d9906150))


### Bug Fixes

* **graph-sink:** expand compact Quipu prefixes before matching recovery reads ([#57](https://github.com/intigraph/chaski/issues/57)) ([14f65b4](https://github.com/intigraph/chaski/commit/14f65b45958ec66e70ee5c565b094a56498d0b28))
* **share:** pin a private embedding provider for repository builds ([#58](https://github.com/intigraph/chaski/issues/58)) ([f94a8fe](https://github.com/intigraph/chaski/commit/f94a8fe4e1c28d76e6f44c3e9673db07daeab6d6))

## [0.3.0](https://github.com/intigraph/chaski/compare/v0.2.4...v0.3.0) (2026-11-01)


### Features

* **cli:** chaski prime per the stack prime contract ([#48](https://github.com/intigraph/chaski/issues/48)) ([73b6482](https://github.com/intigraph/chaski/commit/73b648288857c17018fe5350dacdc5ecd3944da8))
* **github:** routing rules from GitHub activity facts to work requests ([#49](https://github.com/intigraph/chaski/issues/49)) ([83384e3](https://github.com/intigraph/chaski/commit/83384e33d74aedeb2d40ff45237a36326f273bc8))


### Bug Fixes

* **custody:** separate Darwin inode lease from SQLite file locks ([d75de60](https://github.com/intigraph/chaski/commit/d75de603e48b51350fbb1f1a87b535f1f2f6fc03))
* **stream:** resume durable change custody without startup polling ([#46](https://github.com/intigraph/chaski/issues/46)) ([dedfb16](https://github.com/intigraph/chaski/commit/dedfb16d54d3edec9127d3e56bf181b147f9a28e))


### Documentation

* **demo:** show the reactor preserving UNKNOWN state ([#53](https://github.com/intigraph/chaski/issues/53)) ([b03af67](https://github.com/intigraph/chaski/commit/b03af676e9dc2fdebe8affbf44e1f50389d04a9e))
* **readme:** embed the shared Thread Workshop hero ([#52](https://github.com/intigraph/chaski/issues/52)) ([aa2572b](https://github.com/intigraph/chaski/commit/aa2572bdb1aced5ad8c9dc8d742735ab80ef7575))
* **readme:** follow the shared stack sections ([#54](https://github.com/intigraph/chaski/issues/54)) ([22eecf0](https://github.com/intigraph/chaski/commit/22eecf0ad8536aa8b34c372723e9ffaa0cac1dc4))

## [0.2.4](https://github.com/intigraph/chaski/compare/v0.2.3...v0.2.4) (2026-10-25)


### Bug Fixes

* **inbox:** index entity routing to avoid disk sort spill ([#44](https://github.com/intigraph/chaski/issues/44)) ([6e112f4](https://github.com/intigraph/chaski/commit/6e112f48a9126b6e145ab454489709747326c9d4))

## [0.2.3](https://github.com/intigraph/chaski/compare/v0.2.2...v0.2.3) (2026-10-24)


### Bug Fixes

* consume multipart change transactions after verified commit ([#42](https://github.com/intigraph/chaski/issues/42)) ([7527131](https://github.com/intigraph/chaski/commit/75271313a0a93f9980d7af1f012695f4c6f57fdd))

## [0.2.2](https://github.com/intigraph/chaski/compare/v0.2.1...v0.2.2) (2026-10-23)


### Documentation

* synchronize the canonical stack overview ([#40](https://github.com/intigraph/chaski/issues/40)) ([1e88d7f](https://github.com/intigraph/chaski/commit/1e88d7f523fc9ec8f92a8974a11501025e74cba7))

## [0.2.1](https://github.com/intigraph/chaski/compare/v0.2.0...v0.2.1) (2026-10-22)


### Documentation

* synchronize the canonical stack overview ([#38](https://github.com/intigraph/chaski/issues/38)) ([4573e4f](https://github.com/intigraph/chaski/commit/4573e4fbc070c52039b67064c68612bf11c64a75))

## [0.2.0](https://github.com/scbrown/chaski/compare/v0.1.0...v0.2.0) (2026-10-21)


### Features

* block reactor on heap deadlines and matching change events ([#32](https://github.com/scbrown/chaski/issues/32)) ([6a7ecd7](https://github.com/scbrown/chaski/commit/6a7ecd72395e6ba68bbf2876dbe7594e86b91596))
* bridge admitted scheduled slots to signed-run ports ([#24](https://github.com/scbrown/chaski/issues/24)) ([ed83911](https://github.com/scbrown/chaski/commit/ed83911f3e24479e671768d27c74d32a0503fe18))
* **receiver:** bridge signed phases through the fixed Shuttle CLI ([#26](https://github.com/scbrown/chaski/issues/26)) ([87157ea](https://github.com/scbrown/chaski/commit/87157eaf14e593dcd971733a0a62d679085ece8c))
* **schedule:** compute weekly wall-clock UTC deadlines ([#36](https://github.com/scbrown/chaski/issues/36)) ([5dc2cc6](https://github.com/scbrown/chaski/commit/5dc2cc663bfc36fb042076bb797eed2e0dcadd20))
* **scheduled:** signed scheduled work chain — receiver, executor, sink factory, catalogue adapter (folds [#28](https://github.com/scbrown/chaski/issues/28)-[#31](https://github.com/scbrown/chaski/issues/31)) ([#31](https://github.com/scbrown/chaski/issues/31)) ([226aba0](https://github.com/scbrown/chaski/commit/226aba02df6272df3e78b4b5f8d3f85494f8f561))


### Bug Fixes

* require fresh bounded failure-family measurements ([#33](https://github.com/scbrown/chaski/issues/33)) ([fc3c017](https://github.com/scbrown/chaski/commit/fc3c017bdc91b3b08792577e5caf40b76f54904a))

## 0.1.0 (2026-10-15)


### Features

* a separable client label for sink writes; cap deliveries at 5 per tick (&lt;= 1 write/s) ([5e3758c](https://github.com/scbrown/chaski/commit/5e3758c552abebfe8923358b48c7b1e6b350008a))
* add scheduled failure-family alerts and retained leases ([#17](https://github.com/scbrown/chaski/issues/17)) ([60964ee](https://github.com/scbrown/chaski/commit/60964ee22a0c3bfacc4266b2979a4e1fb4000444))
* **consumer:** consume committed transaction streams with durable bounded delivery ([#15](https://github.com/scbrown/chaski/issues/15)) ([89e1f89](https://github.com/scbrown/chaski/commit/89e1f89b8c7019e5041d500929091b11159304a0))
* generalize emitters to any verdict pair; catch a same-verdict re-transition ([b10b4a0](https://github.com/scbrown/chaski/commit/b10b4a09fd305770d52276f9e08ee73c2375d922))
* graph sink — deliver emitter events as aegis:ReactionFiring in quipu ([a8e3f8b](https://github.com/scbrown/chaski/commit/a8e3f8b4b34bfd30d92164bb1d508dc7f14d5e75))
* graph sink — deliver emitter events as aegis:ReactionFiring in quipu ([ee12ba0](https://github.com/scbrown/chaski/commit/ee12ba08d445f0e94deab3f358b98751cf25b2a9))
* **graph_sink:** the read-back accepts eventId under the legacy or the quechua term (aegis-9dpcta.1) ([#4](https://github.com/scbrown/chaski/issues/4)) ([3f1d6a2](https://github.com/scbrown/chaski/commit/3f1d6a23960e15ab14fcfb2d9cf45534b1e89da6))
* keeper label on chaski_rule_firing (the rule owner) ([71df07d](https://github.com/scbrown/chaski/commit/71df07dd8f5823f7ee52de1f43ad8ad2bdd1de6a))
* stage 1 read-only reactor (event tail, schedule rules, metrics, canary) ([4b309df](https://github.com/scbrown/chaski/commit/4b309dfecd1592fcc5fec1f7124a2b970ffe2fd8))
* stage 2 emitters — verdict transitions to an outbox, delivered at least once ([68d2f85](https://github.com/scbrown/chaski/commit/68d2f850f397eec422bfd8758eab0304212a43d4))
* stage 2 emitters — verdict transitions to an outbox, delivered at least once ([543bc75](https://github.com/scbrown/chaski/commit/543bc75faf4640669a688dbefa0a72cb17e8a9bf))


### Bug Fixes

* bind emitter for the load_emitters annotation (ruff F821) ([3ee30d5](https://github.com/scbrown/chaski/commit/3ee30d59c97736c4c146cb7a8b59e37d3dd5daff))
* owner review — scope delivery per emitter, snapshot metrics, scrape ([88842e5](https://github.com/scbrown/chaski/commit/88842e53c40adc77a48d2343c86a16263d3a3884))
* refuse concurrent cursor and inbox consumers (aegis-byan1v) ([#18](https://github.com/scbrown/chaski/issues/18)) ([d68da48](https://github.com/scbrown/chaski/commit/d68da488b16d81647af0c12c02e58f9230cdc606))


### Documentation

* the absent-item known limit (sattler's review of 88842e53) ([43c7dc4](https://github.com/scbrown/chaski/commit/43c7dc41835786d65811365574df14cb00961d5d))
