# Saimo local

Aplicação local em Python para sincronizar o catálogo configurado para SQLite, pesquisar filmes e séries no navegador e organizar downloads em uma pasta definida no ambiente.

## Requisitos

- Python 3.10 ou mais recente
- `ffmpeg` instalado no sistema para juntar fontes HLS (`.m3u8`)
- Acesso ao catálogo configurado em `SAIMO_CATALOGO`

## Instalação

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
if [ ! -f .env ]; then cp .env.example .env; fi
python -m playwright install chromium
```

Edite `.env` para escolher a pasta de destino e, se necessário, ajustar os endereços do catálogo e do proxy. Os caminhos relativos são resolvidos a partir da pasta do projeto.

```dotenv
SAIMO_DOWNLOAD_DIR=./downloads
SAIMO_DB=./data/catalog.db
SAIMO_POSTERS=./static/posters
SAIMO_QUALITY=1080
SAIMO_PARALLEL=2
SAIMO_RESOLVER_PARALLEL=2
SAIMO_RESOLVER_TIMEOUT_SECONDS=300
SAIMO_DOWNLOAD_TIMEOUT_SECONDS=300
SAIMO_SEGMENTOS=4
SAIMO_PROGRESS_SAVE_INTERVAL=5
SAIMO_STORAGE_CACHE_TTL=60
SAIMO_POLLING_ACTIVE_INTERVAL_MS=3000
SAIMO_POLLING_IDLE_INTERVAL_MS=30000
SAIMO_CATALOG_SYNC_POLL_INTERVAL_MS=5000
SAIMO_STORAGE_POLL_INTERVAL_MS=60000
SAIMO_MIN_FREE_SPACE_BYTES=67108864
SAIMO_HTTP_TIMEOUT_SECONDS=30
SAIMO_HTTP_RETRIES=4
SAIMO_DOWNLOAD_CHUNK_BYTES=65536
SAIMO_LOG_LEVEL=INFO
SAIMO_TOKEN=
SAIMO_CATALOGO=https://filmes-saimo.pages.dev
SAIMO_PROXY=https://saimo-tv.pages.dev
SAIMO_TMDB_TOKEN=
SAIMO_TMDB_API_KEY=
SAIMO_EN_MAX_H=1080
SAIMO_OPENSUBTITLES_API_KEY=
```

Para baixar via fontes HLS, instale `ffmpeg` no sistema. Para testar a aba **EN**, configure `SAIMO_TMDB_TOKEN` ou `SAIMO_TMDB_API_KEY` no `.env`; a chave `SAIMO_OPENSUBTITLES_API_KEY` é opcional e habilita a busca de legendas PT-BR.

Sincronize o catálogo PT se quiser carregar essa aba também. A opção `--imagens` salva cópias locais das capas para que a grade não dependa das imagens remotas.

```bash
python sync_catalog.py --imagens
```

Inicie a aplicação:

```bash
mkdir -p data downloads static/posters
uvicorn app:app --host 127.0.0.1 --port 8787
```

Abra <http://127.0.0.1:8787>, selecione **EN** e clique em **Atualizar catálogo EN**. O progresso aparece na própria aba; depois, abra um título e escolha **Original (EN)** para criar um download. Encerre o servidor com `Ctrl+C`. Para acessar a partir de outros dispositivos na rede, use `--host 0.0.0.0` e configure `SAIMO_TOKEN` antes de iniciar o servidor.

## Executar com Docker Compose

Instale Docker Engine com o plugin Compose. Crie `.env` somente se ainda não existir e ajuste os IDs do usuário para que os arquivos gravados nas pastas montadas pertençam à sua conta:

```bash
if [ ! -f .env ]; then cp .env.example .env; fi
id -u
id -g
```

Preencha `SAIMO_UID` e `SAIMO_GID` no `.env` com os valores mostrados acima. Para testar somente o catálogo EN, configure também `SAIMO_TMDB_TOKEN` ou `SAIMO_TMDB_API_KEY`. Depois, construa a imagem e inicie o servidor:

```bash
mkdir -p data downloads static/posters
docker compose build
docker compose up -d
```

Abra <http://127.0.0.1:8787>, selecione **EN** e clique em **Atualizar catálogo EN**. Não é necessário sincronizar o catálogo PT para testar essa aba. Para carregar também o catálogo PT antes de iniciar a aplicação, rode `docker compose run --rm saimo python sync_catalog.py --imagens` entre `build` e `up -d`.

A sincronização do catálogo PT é opcional para testar a aba EN. Para carregar ou atualizar o catálogo PT depois de iniciar o servidor, use o comando da seção “Para atualizar o catálogo depois”.

Se o log mostrar `sqlite3.OperationalError: unable to open database file`, confira se `data/`, `downloads/` e `static/posters/` pertencem ao mesmo UID/GID configurado no Compose. Para corrigir pastas existentes:

```bash
sudo chown -R "$(id -u):$(id -g)" data downloads static/posters
```

Depois recrie o container com `docker compose up -d --force-recreate`.

A interface fica em <http://127.0.0.1:8787>. Banco, capas e arquivos baixados ficam nas pastas `data/`, `static/posters/` e `downloads/` do projeto. O container inclui `ffmpeg`, necessário para fontes HLS.

Para salvar downloads em outra pasta do servidor, configure `SAIMO_DOWNLOADS_PATH` no `.env`. Por exemplo, `SAIMO_DOWNLOADS_PATH=/mnt/storage` monta essa pasta do host dentro do container em `/downloads`. Crie a pasta antes de iniciar e dê permissão de escrita ao usuário configurado por `SAIMO_UID` e `SAIMO_GID`. Filmes são organizados como `/downloads/movies/Título (Ano)/Título (Ano) [dub].mp4`; séries, como `/downloads/series/Série/Season 01/Série - S01E01 [dub].mp4`. A versão de áudio fica no nome do arquivo (`[dub]`, `[leg]` ou `[orig]`).

No Radarr e no Sonarr, mantenha as bibliotecas finais apontando para `/movies` e `/tv`, respectivamente. Os arquivos baixados pelo Saimo ficam na pasta compartilhada `/downloads`; importe-os pelo fluxo de importação manual do Radarr ou Sonarr para que cada programa os organize na biblioteca. O Saimo não se registra como cliente de download nesses programas.

O Compose publica a porta na rede local usando `8787:8787`. Defina `SAIMO_TOKEN` para proteger o acesso quando a porta estiver disponível na rede.

Para atualizar o catálogo depois:

```bash
docker compose exec saimo python sync_catalog.py --imagens
```

Se o catálogo não fornecer pôsteres associados, o sincronizador pode buscá-los no TMDb. Configure `SAIMO_TMDB_TOKEN` no `.env` com o API Read Access Token da sua conta TMDb e rode:

```bash
docker compose up -d --build
docker compose exec saimo python sync_catalog.py --imagens --tmdb-fallback
```

As fichas do catálogo também guardam o ID TMDb. Com `SAIMO_TMDB_TOKEN` ou `SAIMO_TMDB_API_KEY` configurado, ao abrir os detalhes de um título a aplicação busca e armazena em cache resumo, gêneros, pôster e elenco quando esses dados estiverem faltando.

Se o catálogo já estiver sincronizado, processe somente as capas para evitar refazer a sincronização completa:

```bash
docker compose exec saimo python sync_catalog.py --somente-capas --imagens --tmdb-fallback
```

Essa etapa mostra o progresso das buscas e downloads. Resultados sem pôster também ficam em cache; para refazer essas buscas após atualizar a credencial ou o catálogo, apague a tabela `tmdb_poster_cache` do SQLite.

Para repetir somente as buscas que já tinham sido feitas sem encontrar capa, acrescente `--refazer-cache-negativo` ao comando de capas.

O fallback só consulta títulos sem capa e grava as imagens em `static/posters/`. A busca usa o tipo (filme/série), o título e o ano quando disponível; títulos sem correspondência confiável ficam sem capa. A utilização da API e das imagens deve seguir os [termos do TMDb](https://www.themoviedb.org/api-terms-of-use).

Para acompanhar o serviço ou encerrá-lo:

```bash
docker compose logs -f saimo
docker compose down
```

## Uso

- A busca aceita título e filtro por filmes ou séries.
- A aba **EN** monta a lista de títulos disponíveis pela API de catálogo do VixSrc (`/api/list/movie` e `/api/list/tv`, sem parâmetro de idioma) e usa o TMDb para completar títulos, sinopses, capas e temporadas. Como o feed do VixSrc não filtra idioma, o catálogo EN mantém apenas títulos com `original_language=en` no TMDb. A aba EN exibe título e pôster em inglês, sem substituir os dados exibidos na aba PT; quando uma capa inglesa não está disponível, a EN não reutiliza uma capa de outro idioma. Configure `SAIMO_TMDB_TOKEN` ou `SAIMO_TMDB_API_KEY`. Por padrão, os dados do TMDb ficam em cache até serem atualizados. Defina `SAIMO_EN_FULL_SYNC=true` no `.env` para ignorar o cache e sincronizar toda a lista do VixSrc; depois da atualização, volte a variável para `false` para reutilizar o cache e processar apenas os dados que faltam ou os títulos novos. A atualização completa ignora `SAIMO_EN_CATALOG_LIMIT`; na sincronização comum, essa variável limita a quantidade de títulos processados. Use `0` para processar toda a lista mesmo na sincronização comum; sem a variável, o limite padrão é 300. Reinicie ou recrie a aplicação após alterar o `.env`. Os downloads EN tentam VixSrc primeiro e mantêm VidLink, VidSrc e captura como alternativas. Para busca de legendas PT-BR, configure `SAIMO_OPENSUBTITLES_API_KEY`; sem ela, o vídeo baixa normalmente e o job indica que a legenda não foi consultada. A imagem Docker também instala yt-dlp e Chromium para os resolvedores EN.
- A aba **Veranimi** importa os animes publicados por `verani.me` para uma lista local. Clique em **Atualizar catálogo Veranimi** para carregar ou renovar os títulos. A lista completa de episódios é consultada ao abrir um anime; os episódios baixados ficam organizados como séries e identificados como legendados em espanhol. O downloader resolve o primeiro servidor HLS do episódio e baixa os segmentos com os cabeçalhos exigidos pelo site.
- Clique em um título para ver pôster, gêneros, resumo, elenco e versões/fontes disponíveis. Para séries, a janela lista temporadas e episódios com fontes, e permite escolher a temporada e episódios (`primeiro`, `todos`, `1,3,5` ou `1-3`).
- A aba **Downloads** mostra o percentual, a velocidade, a estimativa de término e o tempo decorrido dos downloads em andamento, além de um resumo de velocidades e estados da fila. Arquivos concluídos aparecem nas tabelas de filmes e séries, com tamanho e data e hora da conclusão.
- Na fila, use **Pausar**, **Retomar** e **Cancelar e apagar dados** para controlar cada job.
- **Limpar lista** pede confirmação, oculta do histórico jobs em fila, pausados, concluídos, com erro ou cancelados; downloads ativos e arquivos completos são preservados.
- A pasta de destino é carregada ao iniciar o servidor. Reinicie o processo para aplicar uma mudança no `.env`.
- A API de documentação fica em <http://127.0.0.1:8787/docs>.

## Notas

- A primeira sincronização pode levar alguns minutos. Execute novamente para atualizar o catálogo.
- `SAIMO_RESOLVER_PARALLEL` controla quantas fontes são resolvidas simultaneamente (padrão 2); `SAIMO_PARALLEL` controla quantos arquivos são baixados ao mesmo tempo (padrão 2). `SAIMO_SEGMENTOS` controla os segmentos paralelos de cada fonte HLS (padrão 4).
- Jobs enfileirados e pausados são persistidos no SQLite e retomados quando o servidor reinicia. Pausas preservam partes concluídas; downloads HTTP retomam do ponto salvo quando a fonte aceita requisições Range, e HLS reutiliza segmentos já baixados. `SAIMO_RESOLVER_TIMEOUT_SECONDS` define o limite para resolver fontes (300 segundos por padrão); após três reencaminhamentos por timeout, o job é marcado com erro. `SAIMO_DOWNLOAD_TIMEOUT_SECONDS` define quanto tempo o download pode ficar sem progresso (300 segundos por padrão); ao atingir o limite, o job volta ao fim da fila e mantém o progresso parcial quando a fonte permite retomada. Esse limite é renovado apenas quando há avanço, então uma transferência ativa pode durar mais de cinco minutos.
- A interface consulta downloads ativos a cada 3 segundos e fica em 30 segundos quando não há trabalho ativo. Consultas periódicas param com a aba do navegador oculta e são atualizadas ao voltar. O histórico é carregado ao abrir Downloads e atualizado quando os contadores mudam; o espaço do filesystem é consultado a cada 60 segundos e usa cache no servidor.
- A tela de Downloads não mantém uma lista geral de concluídos: os arquivos ficam nas tabelas de filmes e séries, com horário de conclusão. A API `/api/jobs/completed` continua disponível para clientes existentes.
- `SAIMO_PROGRESS_SAVE_INTERVAL` agrupa gravações intermediárias de progresso no SQLite; conclusão, pausa, cancelamento e falha continuam sendo persistidos imediatamente. `SAIMO_STORAGE_CACHE_TTL` define o TTL do cache de capacidade do filesystem. `SAIMO_MIN_FREE_SPACE_BYTES` reserva espaço livre (64 MiB por padrão), e a transferência verifica novamente o espaço durante gravações grandes. `SAIMO_DOWNLOAD_MIN_TOTAL_BYTES` pode exigir uma capacidade mínima para o volume de downloads; configure-o para `4000000000000` no host com mergerFS de aproximadamente 8 TB para impedir gravações no disco raiz se a montagem não estiver presente.
- Arquivos `.part` e segmentos HLS ficam ao lado do destino final dentro de `/downloads`, mantendo a retomada e a movimentação no mesmo filesystem. O endpoint de armazenamento informa a ocupação do filesystem montado, não calcula o tamanho recursivo da pasta de downloads.
- Playwright só abre Chromium quando um resolvedor precisa de captura no navegador; o navegador e o cliente HTTP da thread são fechados ao terminar o job. A cache de verificações EN tem limite de 2.048 entradas.
- O Compose habilita `init`, espera até 75 segundos no encerramento, limita a rotação do log e usa `/health` como healthcheck leve. As linhas de acesso HTTP bem-sucedidas do Uvicorn ficam desabilitadas; os avisos e erros da aplicação continuam disponíveis nos logs.
- A busca usa o tokenizer trigram do FTS5 quando a versão de SQLite o oferece; em versões sem esse recurso, usa busca SQLite convencional.
- Fontes DASH (`.mpd`) e playlists HLS criptografadas ou com mapas/faixas de bytes não são suportadas; a fila informa esse motivo no erro do job.
- `SAIMO_TOKEN` protege a API e os arquivos servidos por `/media`. Deixe o servidor acessível apenas a pessoas de confiança.
- O serviço lê as listas e fontes do catálogo configurado. Use fontes e baixe arquivos apenas quando tiver autorização para isso.

### Resolvedor Byse/Ahetxy (Veranimi)

O Servidor 1 do Veranimi consulta metadados em `https://api.byse.sx/v2` com `BYSE_API_KEY`, que deve ficar apenas no ambiente do container (por exemplo, em `.env`, nunca no código ou em logs). `BYSE_BASE_URL` altera a API. `BYSE_MAX_QUALITY` define a qualidade máxima (padrão `1080p`). O perfil persistente do navegador usa `/app/data/byse-profile` e o estado de sessão usa `/app/data/byse-state.json`; personalize com `BYSE_PROFILE_DIR` e `BYSE_STATE_PATH`. `CAPTCHA_WAIT_SECONDS` limita a espera pelo checkbox (padrão 45 segundos).

O resolvedor consulta a duração, qualidades e legendas; tenta a camada premium apenas quando a conta informa que os links de stream estão habilitados; depois tenta capturar o HLS dentro do iframe aberto pela página original; por fim, usa a página oficial de download e aguarda o reCAPTCHA e a contagem regressiva. Um artefato só segue para a fila depois que o `ffprobe` confirma pelo menos 120 segundos e ao menos 90% da duração informada pela API. A camada oficial não resolve desafios de imagem: se o checkbox não for confirmado dentro do prazo, a tentativa termina. O arquivo validado é transferido para a fila existente por uma URL HTTP local temporária, que aceita retomada e expira após uma hora.

Para inspecionar um arquivo sem iniciar a captura ou o download, configure `BYSE_API_KEY` no ambiente e rode `python -m saimo_veranimi --code <codigo-12-caracteres> --dry-run`.
