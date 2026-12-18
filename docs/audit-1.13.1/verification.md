# Как повторить и интерпретировать проверки

[Приоритеты](README.md) · [Клиент](sync.md) · [Интерфейс](design.md) · [Операции](operations.md)

**Успех опыта означает, что исходное поведение 1.13.1 воспроизвелось.** В [safety.mjs](safety.mjs) есть проверки опасного результата. При исправлении перенести соответствующий сценарий в штатные тесты, заменить ожидание безопасным и оставить контрольный случай. Нельзя использовать совпадение со старой таблицей отказов как критерий нового выпуска.

## Что именно проверено

[Предыдущая инвентаризация](../1.13-audit.md) описывает работу над 1.13. В [разнице 1.13.0 и 1.13.1](https://github.com/Savemech/obsetync/compare/1.13.0...1.13.1) изменены 25 файлов в `plugin/src`, `crates/sync-core/src` и `crates/sync-server/src` вместе. Поэтому старые логи задают условия для проверки. Выводы о поведении 1.13.1 опираются на текущий код и воспроизведение.

| Уровень | Объект | Граница вывода |
|---|---|---|
| Факты из отчётов | Клиент 1.12.10 на iPad, 1.12.5 и 1.13.0 на десктопе | Исторические проявления. Они не показывают состояние устройств сейчас |
| Эксперимент | TypeScript тега 1.13.1, опубликованные WASM, отдельный рабочий поток из опубликованного JS, опубликованный Linux-сервер | Код сборки и источники проверены по отдельности. Полный плагин в настоящем Obsidian не запускали |
| Модель | Инъекция порядка событий, виртуальное время, тестовая база, собственная оболочка интерфейса | Решения алгоритма и число обращений. Не пропускная способность, расход памяти iOS или вероятность события |
| Обзор | Код, настройки по умолчанию, инструменты поставки, Impeccable, ручная проверка двумя независимыми рецензентами | Покрытие перечисленных ветвей. Фактическая доступность сети, настройки работающего сервера и состояние пользовательских копий неизвестны |
| Предложение | [Макет](preview.html), пороги приёмки, план работ | Это ориентиры и изолированные опыты. Продукт и пользовательские данные не менялись |

## Исходники и артефакты

Запуск из корня изолированной копии репозитория на Linux x86_64. Использованы Node 26.13.1, npm 11.20.0, TypeScript 5.9.3, esbuild 0.21.5 и Rust 1.95.0. Для `worker.mjs` нужен Node с `worker_threads`. Для проверки tar в `restore.mjs` требуется Python 3 со стандартной библиотекой. Для TLS нужны поддержка гибридной группы в Node и CLI `openssl`. Для серверных тестов требуется доступ к временным портам только на `127.0.0.1`. В примерах `rtk proxy` прозрачно запускает следующую команду.

1. Взять [ревизию 859db71](https://github.com/Savemech/obsetync/tree/859db71fbeda3afbc736ce73896b7389505c6ff0) с этим каталогом аудита. Если аудит открыт на более позднем коммите, сравнить исходники. При отличиях скопировать только папку аудита в отдельную чистую копию тега. Установить зависимости по lockfile именно в тестовой копии.
2. Скачать [релиз 1.13.1](https://github.com/Savemech/obsetync/releases/tag/1.13.1) в новый временный каталог. Сравнить SHA-256 с опубликованными значениями до исполнения. Приведённые отпечатки проверяют идентичность байтов. Они не являются независимой подписью автора.

```bash
rtk git diff --exit-code 859db71fbeda3afbc736ce73896b7389505c6ff0 -- plugin/src plugin/scripts plugin/package.json plugin/package-lock.json crates/sync-core crates/sync-server
rtk proxy npm ci --prefix plugin
a=docs/audit-1.13.1
t=$(rtk proxy mktemp -d)
rtk proxy gh release download 1.13.1 --repo Savemech/obsetync --dir "$t/flat"
rtk proxy sha256sum "$t/flat/artifact-manifest.json" "$t/flat/obsetync-1.13.1.zip" "$t/flat/sync-server"
rtk proxy node scripts/release-artifact-manifest.mjs verify "$t/flat" obsetync-1.13.1.zip
```

| Файл | SHA-256 |
|---|---|
| `artifact-manifest.json` | `3e7a612543d865a4bd03d362ab4a461747a6226f14de86041ba924d934dfcb24` |
| `obsetync-1.13.1.zip` | `03dae3f40923094596d8a8907f1a3085d33cb75d9862dd67e9bca62b7da2964f` |
| `sync-server` | `451af0f6ae2e0d9b048f2c2ba82400a6ad9d06cf80eaf74a727c2db8fb0bbd1d` |
| `obsetync/main.js` | `7d2c117bd7b3d5cb231b322cfc8cea313c70a58d5eb7f65de5bfa31a0679dae9` |

```bash
rtk proxy unzip -q "$t/flat/obsetync-1.13.1.zip" -d "$t"
rtk proxy sha256sum "$t/obsetync/main.js"
server="$t/flat/sync-server"
rtk proxy chmod 700 "$server"
rtk proxy "$server" --version
rtk proxy node scripts/release-provenance.mjs verify-server "$server" 1.13.1 859db71fbeda3afbc736ce73896b7389505c6ff0 clean
```

У всех 12 файлов совпали размер и SHA-256 из метаданных GitHub. Штатные проверки манифеста и идентификатора сборки сервера прошли. Все семь файлов из ZIP совпали побайтно с отдельными файлами плагина. Это подтверждает согласованность вариантов установки на момент проверки. Сами образы контейнеров в этом опыте не загружались.

**Совместимость Linux.** На проверенном хосте с glibc 2.31 загруженный сервер не запускался напрямую, загрузчик сообщал об отсутствующих версиях символов GLIBC_2.32, GLIBC_2.33 и GLIBC_2.34. В опытах тот же файл запускался через отдельный загрузчик glibc 2.40 из Nix с соответствующим `--library-path`. Системные библиотеки не менялись. В отчёте штатного стенда хеш исполняемого пути тогда относится к скрипту запуска. Сам бинарник проверен отдельно по таблице. Для повтора нужен совместимый хост, иначе на этом шаге остановиться. Не подменять сборку, сохраняя прежнюю метку измерения.

Хеши уже лежавших на диске локальных артефактов отличались от релизных. Это не устанавливает причину различия. Для опыта с лимитами и рабочим потоком взяты именно файлы из проверенного архива. [CI](https://github.com/Savemech/obsetync/actions/runs/47778914612) и [Release](https://github.com/Savemech/obsetync/actions/runs/47779366686) исходной ревизии завершились успешно по GitHub CLI. Это статусы тега, они не включают новые проверки из этого каталога.

## Сохранность и бюджет

```bash
rtk proxy node "$a/safety.mjs"
rtk proxy node "$a/mobile.mjs"
rtk proxy node "$a/worker.mjs" "$t/obsetync"
rtk proxy cargo build --locked -p sync-core --target-dir "$t/rust"
rtk proxy rustc --edition 2021 "$a/verify-tree.rs" --extern "sync_core=$t/rust/debug/libsync_core.rlib" -L "dependency=$t/rust/debug/deps" -o "$t/verify-tree"
rtk proxy node "$a/rebuild.mjs" "$t/obsetync" "$t/verify-tree"
rtk proxy node "$a/rebuild.mjs" "$t/obsetync" --updates
```

- [Сохранность](safety.mjs) в [тестовом окружении](model.mjs) — 17 сценариев `CHECK`. В трёх удалениях `ADAPTER` считает реальные чтения и удаления временного файла. `remoteReads` отдельно считает запросы содержимого. Строка `RECOVERY` подтверждает сохранение новой даты при пропуске файла и проверку версии после успешного повтора. Для проверки большого файла модель передаёт размер и останавливается на границе запроса целиком. Она не выделяет 96 МиБ.
- [Запись на мобильном](mobile.mjs) — 11 строк `ADAPTER`, три одинаковых повтора. Сопоставлять по полям `name`, `apply`, `echo` и `delay` с [mobile.tsv](mobile.tsv). Число обращений относится к замещённым методам адаптера. Запросы сгруппированы, длительность физической операции неизвестна.
- [Рабочий поток](worker.mjs) — прочитан только проверенный `main.js` из архива, 4 372 433 Б. Код потока извлечён из строкового литерала. Проверены готовность SIMD, хеш, разбиение и реакция на неверный размер. Приложение Obsidian и Electron в опыте не участвуют.
- [Восстановление](rebuild.mjs) — 32 сочетания и ещё семь повторов после успешной первой сборки на 33 807 путях. [rebuild.tsv](rebuild.tsv) содержит 15 успешных первых сборок и пять повторных успехов. В двух повторных отказах проверено сохранение старого дерева. [Читатель Rust](verify-tree.rs) сверяет содержимое результата независимо от JS через ту же библиотеку `sync-core`. Без необязательного второго аргумента такой проверки нет.
- [Изменение дерева](updates.tsv) — режим `--updates` сравнивает работу с одной папкой из многих, с 64 разными папками и со всеми файлами под одним верхним каталогом. В каждом из 15 сочетаний проверены отмена и повторная попытка, сверка с полной сборкой на том же WASM и освобождение учтённой памяти. Дополнительная полная сборка находится за рамками лимита тестируемой операции.

## Нативный стенд

В той же **отдельной чистой копии** без пользовательских сборок и служебных данных плагина поместить обе пары JS и WASM (scalar и SIMD) из проверенного ZIP в каталог стенда. Основной опыт создаёт по пять независимых очередей для двух сценариев. Остановить параллельные сборки и другие замеры. Стенд принимает новый файл только в `/tmp` с [определённым именем](../../plugin/scripts/bench-native-root.mjs#L76-L78). На общем хосте основная серия из десяти прогонов вместе с подготовкой и контролем заняла около 67 минут. Четыре диагностических запуска замерялись отдельно.

```bash
rtk proxy mkdir -p plugin/wasm
rtk proxy cp "$t/obsetync/sync_core.js" "$t/obsetync/sync_core_bg.wasm" plugin/wasm/
rtk proxy cp "$t/obsetync/sync_core_simd.js" "$t/obsetync/sync_core_simd_bg.wasm" plugin/wasm/
rtk proxy sha256sum plugin/wasm/sync_core_simd_bg.wasm
rtk proxy node scripts/verify-wasm-parity.mjs plugin/wasm
rtk proxy node scripts/verify-wasm-memory.mjs plugin/wasm
rtk proxy node --test plugin/scripts/browser-probe.test.mjs plugin/scripts/browser-hash-worker.test.mjs
rtk proxy node plugin/scripts/test-native-root-mutation-complexity.mjs
rtk proxy node plugin/scripts/test-native-root-crash-recovery.mjs --case objects-before-root --binary "$server"
rtk proxy node plugin/scripts/test-native-root-crash-recovery.mjs --case root-accepted-before-response --binary "$server"
rtk proxy node plugin/scripts/test-native-ws-data.mjs --binary "$server"
name=$(rtk proxy node -p 'require("node:crypto").randomUUID()')
bench="/tmp/obsetync-native-root-results-$name"
rtk proxy node plugin/scripts/bench-native-root.mjs --case all --files 25000 --runs 5 --binary "$server" --output "$bench.json"
rtk proxy node -e 'const r = require(process.argv[1]); console.log(r.qualification, r.summary)' "$bench.json"
rtk proxy node plugin/scripts/bench-native-root.mjs --case auto-edits --files 25000 --runs 1 --binary "$server" --output "$bench-auto.json"
rtk proxy node plugin/scripts/bench-native-root.mjs --case audit-edits --files 25000 --runs 1 --binary "$server" --output "$bench-audit-25000.json"
rtk proxy node plugin/scripts/bench-native-root.mjs --case audit-edits --files 512 --runs 1 --binary "$server" --output "$bench-audit-512.json"
rtk proxy node plugin/scripts/bench-native-root.mjs --case audit-edits --files 4096 --runs 1 --binary "$server" --output "$bench-audit-4096.json"
```

- [Сравнение scalar и SIMD](../../scripts/verify-wasm-parity.mjs) вернуло `parity=true`. [Проверка выделений и освобождений](../../scripts/verify-wasm-memory.mjs#L4272-L4306) завершилась без ошибок. На входах по 25 000 файлов пройдены все 24 цикла — две сборки × два распределения путей × v1 и v2 × три повтора. Это проверяет выделения конкретного экземпляра WASM. Память всего процесса, очереди JS и пределы iOS измеряются отдельно.
- [Тест пробы](../../plugin/scripts/browser-probe.test.mjs) и [тест браузерного потока](../../plugin/scripts/browser-hash-worker.test.mjs) прошли. В тестовой сборке IIFE esbuild предупреждал о пустом `import.meta` в сгенерированном коде загрузки по URL. В проверенных вызовах переданы байты WASM, запасной путь через `import.meta.url` не проверен. При загрузке JS через Node также было предупреждение `MODULE_TYPELESS_PACKAGE_JSON`. Перед сменой формата модуля проверять отдельно точку входа Obsidian, фоновый поток и резервную загрузку.
- SHA-256 WASM SIMD `d9c40bddf6a20332a4519e40f99d9cdd4734b322bfc45e658f1fff02f2ca27cb`. [Проверка сложности](../../plugin/scripts/test-native-root-mutation-complexity.mjs) прошла для 25 000 файлов под одним префиксом. Оба [аварийных завершения клиента](../../plugin/scripts/test-native-root-crash-recovery.mjs) дали `passed=true`.
- [WS](../../plugin/scripts/test-native-ws-data.mjs) прошёл на четырёх подключениях. Проверены фрагменты OBW2 в обоих направлениях, чередование запросов, приоритет управления и отмены, восстановление после разрыва и отдельный сеанс OBW1 после отказа в OBW2. Это проверка функций протокола. Измерение скорости ниже использует только HTTP.
- [Результаты](native.tsv) взяты из `results` в порядке исполнения. Миллисекунды и скорость округлены до тысячных. `bulkFilesSec` учитывает 25 000 исходных файлов. `exactP95Ms`, `exactMaxMs` и `opportunitiesP95` относятся к `callbackToExactAccepted` и `callbackToExactAcceptedRootOpportunity`. Прочерк означает отсутствие событий. `firstMs` отсчитывается до ответа о принятии первого корня. Числа вызовов и суммы времён взяты из `metrics.methods`. RSS — наибольшее из наблюдений `metrics.memory.sampledMax.rss`. `coldHashes` — сверенные новым процессом источники. `exactCold`, `pending`, `intent` — результат сравнения корня, остаток журнала и наличие незавершённой публикации. Подробности и интерпретация в [разделе о скорости](sync.md#25-тысяч-готовых-заметок-на-десктопе).

- [Четыре диагностики](diagnostics.tsv) записаны отдельно, по одному запуску. Столбцы `journal*` соответствуют `callback.callbackToJournal`. `automaticCompletionMs` — от первого старта автоматической отправки до завершения цепочки. `burstToReturnMs`, `reviewReturnToExactP95Ms` и `wholeReviewMs` взяты из `audit`. Их смысл и ограничения приведены в [разделе о первой сверке](sync.md#если-начать-писать-во-время-первой-сверки). Порядок в таблице по сценарию и размеру набора. Основная серия и отдельные диагностики выполнялись на общем хосте. Во время части прогонов шли лёгкие проверки и пробы браузера.

## История и соединение

```bash
rtk proxy node "$a/restore.mjs" "$t/obsetync" "$server"
rtk proxy node "$a/tls-smoke.mjs" "$server"
```

[Восстановление](restore.mjs) использует [клиент на Node](native.mjs), создаёт собственное временное хранилище и несколько процессов по очереди. В памяти добавлены точки копирования к [штатному стенду](../../plugin/scripts/lib/native-root-server.mjs). Другие пути к данным и адреса серверов не принимаются. Запускать только с доверенным исполняемым файлом. Ожидаемые результаты — `PASS` после возврата и второго запуска, второй `PASS` при сверке двух tar без распаковки на диск, три `OBSERVED` — отсутствие текущей версии в списке и принятие неполного снимка через API и форму админки. Неполная копия создаётся отдельно от обеих целых копий. [TLS](tls-smoke.mjs) использует одноразовый сертификат в памяти. Без аргумента проверяются только библиотечный обмен и два отказа. С бинарником добавляются регистрация, HTTPS и WSS. В отдельном процессе Node в качестве доверенного сертификата оставляется только тестовый. Проверка не требует отключения проверки сертификатов или внесения изменений в хранилище доверия системы. В [анализе эксплуатации](operations.md) перечислены проверки, которых недостаточно для перехода рабочей среды.

## Дизайн

[Экраны 1.13.1](surfaces.tsv) измерялись отдельно от [предложения](preview.html). Колонки `W/A` содержат число предупреждений и рекомендаций детектора для данной страницы. `layoutPx` и `docPx` — ширина области раскладки и высота документа в CSS-пикселях. В колонках axe приведены группы нарушений, прочерк означает отсутствие обнаруженных нарушений в выбранных правилах. Отсутствие срабатывания не подтверждает полную доступность.

Для макета установить `playwright-core` и `axe-core` во временный каталог и указать совместимые браузеры. Для Chromium использованы Playwright Core 1.62.1 и Chromium 151.0.7922.34, для Linux WebKit — Playwright Core 1.48.2 и сборка r2092. В обоих случаях axe-core 4.14.1. Конкретный движок задаётся первым аргументом. `AUDIT_BROWSER_BINARY` нужен при нестандартном расположении браузера. По умолчанию используется исполняемый файл из кэша Playwright. Пример для отдельного тестового окружения с установленными движками.

```bash
rtk proxy npm install --prefix "$t/chromium" playwright-core@1.62.1 axe-core@4.14.1
rtk proxy npm install --prefix "$t/webkit" playwright-core@1.48.2 axe-core@4.14.1
rtk proxy env NODE_PATH="$t/chromium/node_modules" node "$a/check-preview.mjs" chromium
rtk proxy env NODE_PATH="$t/webkit/node_modules" node "$a/check-preview.mjs" webkit
rtk proxy env NODE_PATH="$t/chromium/node_modules" node "$a/worker.mjs" "$t/obsetync" chromium
rtk proxy env NODE_PATH="$t/webkit/node_modules" node "$a/worker.mjs" "$t/obsetync" webkit
```

[Вариант проверки воркера с браузером](worker.mjs) повторяет тест рабочего стола и дополнительно запускает штатный браузерный пул в пустой вкладке. Для каждой библиотеки WASM сначала проверяется SHA-256. В каждом движке ожидаются два `PASS`. С включённой имитацией `offline` в тестовом WebKit не стартовал даже минимальный контрольный воркер из Blob. В повторе без имитации, с перехватом и отказом для всех внешних URL, прошли и контроль, и оба варианта ObsetyNC. Это ограничение конкретного стенда. Работу без сети в Obsidian следует проверить отдельно.

[Повтор исходных экранов](check-original.mjs) сначала готовит тестовый набор. Двенадцать экранов плагина собираются из TypeScript и [настроек стенда](fixture/state.js) с имитацией [API и DOM Obsidian](fixture/obsidian.js), [его стилей](fixture/host.css) и настоящим [стилем плагина](../../plugin/styles.css). В девяти состояниях админки используется HTML сервера. Для них созданы три тестовые версии по три файла и две регистрации, а также одноразовый код с заменой на демонстрационный. После остановки сервера через локальный стенд доступны только синтетические страницы и ответы на чтение. Откат и выдача настоящего доступа из браузера невозможны.

```bash
rtk proxy env NODE_PATH="$t/chromium/node_modules" node "$a/check-original.mjs" chromium "$t/obsetync" "$server"
rtk proxy env NODE_PATH="$t/webkit/node_modules" node "$a/check-original.mjs" webkit "$t/obsetync" "$server"
```

На каждом движке проверяется совпадение колонок размеров и групп axe при ширине 390 px, страницы также открываются при 768 и 1 366 px. Скрипт выбирает версию и файл в обозревателе, показывает ширину панели сравнения. На проверенном окружении повтор дал 200 / 200 / 586 px в обоих движках. Системные шрифты, тема, случайные хеши, время, браузер и изменения окружения могут поменять перенос строк. Расхождение с таблицей — повод изучить экран.

**Детектор.** Использовать [Impeccable с исходной ревизией навыка](https://github.com/pbakaus/impeccable/tree/71fe3b32d1ecbef3dd3bc081d559de5b2d584f37/.agents/skills/impeccable), `IMPECCABLE_BIN` должен указывать на проверенный исполняемый файл движка. В стенде Linux x64 SHA-256 файла `engine-v0.1.51` равен `0354725e3ddf16801514decb27d0a21d41c2451b524608065f07689cfa57c3d8`. Для явного выбора Chromium есть `IMPECCABLE_BROWSER`. Режим `impeccable` в том же скрипте вызывает `detect --json --viewport` для трёх указанных в таблице размеров на всех страницах. Повтор на тестовом сервере из релиза подтвердил все ячейки `W/A`, включая суммы 32, 48 и 54. Код выхода 2 при наличии результатов ожидаем. Процессу браузера нужен доступ к локальному стенду. Для воспроизведения под изолированным CI использовано окружение `CI=1` и headless Chromium. Запускать в изолированном тестовом окружении.

```bash
rtk proxy node "$a/check-original.mjs" impeccable "$t/obsetync" "$server"
```

[Проверка макета](check-preview.mjs) открывает только локальный HTML. `--capture` сохраняет кадры в новый временный каталог. Ожидание на каждом движке — 90 сочетаний и 132 вызова axe без нарушений по выбранным правилам. [Описание ограничений](design.md#как-проверяли) включает проверку увеличенного текста, клавиатуры, возврата фокуса и прокрутки.

## Кандидаты на удаление

В отдельной копии `git archive 859db71` проверены исходное состояние, четыре изменения по отдельности и их сочетание. В рабочем коде ничего не удалено. Поиск по репозиторию не охватывает внешние импорты исходных модулей.

| Очередь | Изменение и проверка | Ограничение |
|---|---|---|
| 1 | Убрать [HashSourceBudgetTuning](../../plugin/src/hash-source-budget.ts#L46) и его импорт типа. Проверить `hash-source-budget` и `transient-memory` | Тип отсутствует в JS. Ускорения ждать неоткуда |
| 2 | Заменить три тестовых вызова [negotiateWsDataPayloadBytes](../../plugin/src/ws-data-codec.ts#L296) на `negotiateWsDataCapability(...)?.maxPayloadBytes ?? null`. Удалить обёртку. Пройдено 5 609 проверок `ws-data-codec` | Сохранить обработку неверных лимитов и совместимость версий WS |
| 3 | Перенести [renderActiveSyncStatus](../../plugin/src/sync-status.ts#L415) к тестам. Тесты `sync-status` сохранены и прошли | Оставить рабочий `SyncStatusPresenter` и проверку отсутствия путей в статусе |
| 4 | Заменить в тестах [HashSourceBudget и три старых имени](../../plugin/src/hash-source-budget.ts#L7-L11) прямым использованием `TransientMemoryBudget` и основных экспортов. Пройдено 59 и 65 проверок двух наборов | Исключены только три проверки тождества старых имён. Сначала подтвердить, что внешних потребителей нет, либо оставить совместимость на переходный период |

В каждом варианте прошли `tsc --noEmit`, `npm run build` и соответствующие тесты. Полный `npm test` прошёл для исходного и совмещённого вариантов. В сборке из архива без Git использовались `OBSETYNC_BUILD_ALLOW_LOCAL_UNKNOWN=1` и `OBSETYNC_BUILD_SOURCE_STATE=local-unknown`. С одинаковыми локальными входами WASM размер `main.js` до и после составил 4 352 184 байта. Первые три отдельных изменения дали идентичный файл. При четвёртом изменился хеш. Эти результаты применимы только к данной тестовой сборке. Подтверждена возможность упростить код, измеримого уменьшения пакета нет. Убирать по одному изменению, возвращать отдельным обратным коммитом.

**Сохранить до отдельной проверки.** [Проверки аварий после записи](../../crates/sync-server/src/pack_store.rs#L146-L152), [условную сборку WASM](../../crates/sync-core/Cargo.toml), старые декодеры, миграции и переключение форматов. Предупреждение Rust в одном наборе флагов не доказывает, что ветка не используется в другой сборке. Для уборки файлов и истории применять [отдельные правила](operations.md#4-что-и-когда-освобождать).

## Штатные проверки

```bash
rtk proxy node plugin/node_modules/typescript/bin/tsc --noEmit -p plugin/tsconfig.json
rtk proxy npm --prefix plugin test
rtk proxy cargo test --locked -p sync-server
rtk proxy cargo test --locked -p sync-core --features wasm
rtk proxy cargo check --locked -p sync-core --features wasm --target wasm32-unknown-unknown
rtk proxy env RUSTFLAGS=-Ctarget-feature=+simd128 cargo check --locked -p sync-core --features wasm-simd --target wasm32-unknown-unknown
rtk proxy node --test scripts/admin-explorer.test.mjs
rtk proxy bash scripts/deploy-plugin.test.sh
rtk proxy bash scripts/deploy-server.test.sh
rtk proxy node scripts/check-release-version.test.mjs
```

Прошли типизация, тесты плагина, серверные тесты (351 пройден, один пропущен), 396 тестов `sync-core` с флагом `wasm` на хосте, проверка сборки под `wasm32-unknown-unknown` в обычном режиме и с SIMD, тест обозревателя, по шесть сценариев скриптов установки и восемь проверок версии. В тестах установки используются подмены внешних команд и временные файлы. Реального деплоя, обновления, очистки или принудительного восстановления не проводилось.
