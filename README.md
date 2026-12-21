# Catálogo de mídia · Polilaminina

Aplicativo local para coletar candidatos, fazer a triagem humana, organizar comentários de vídeos aprovados e preparar respostas JSON para uma IA.

## Abrir no Windows

Instale Python 3.10 ou mais recente e execute `iniciar.bat`. Na primeira abertura, o arquivo instala Playwright e Chromium. O catálogo abre em `http://127.0.0.1:8765`.

O Chromium de coleta usa uma sessão isolada e não abre o perfil pessoal do Chrome. O programa não solicita login. A busca usa o YouTube público e pode retornar resultados diferentes conforme a busca e o momento da coleta.

Os testes automatizados usam páginas simuladas e verificam as regras da árvore, a paginação, os filtros, a contagem visível de comentários e os fluxos CSV. Eles não executam uma coleta real no YouTube nem acessam uma conta do YouTube Data Tools.

## Coleta de vídeos

Fase 1: 01/09/2025 a 28/02/2026. Fase 2: 01/07/2026 a 31/12/2026.

Informe as sementes uma por linha e escolha quantas sementes e quantos IDs novos deseja nesta rodada. A quantidade é por rodada, não o total já existente no catálogo. Cada semente começa em K1 com resultados da busca. K2, K3 e K4 expandem as recomendações de cada vídeo-pai, até três filhos por pai em cada nível. O coletor só cadastra candidatos cujo título ou descrição contenha a palavra “polilaminina”, e só os conta na amostra se a data estiver dentro da janela selecionada. A quantidade definida na rodada é uma meta total por semente; a coleta percorre os níveis até atingir a meta ou esgotar os ramos carregáveis. IDs repetidos ficam em uma ficha; cada origem fica no histórico.

Também é possível importar CSVs de vídeo. O catálogo preserva título, canal, ID, URL, data, visualizações, comentários, gostei, duração, descrição, semente, camada e origem. Dados ausentes permanecem ausentes.

## Triagem dos vídeos e Data Tools

Abra o link do vídeo pela ficha, inicie o cronômetro e escolha “Entra” ou “Não entra”. A justificativa é opcional para inclusão e obrigatória para exclusão. O botão “Liberar para Data Tools” só funciona depois de todas as fichas terem decisão humana. Em seguida, selecione o período e exporte os IDs aprovados para a coleta manual no YouTube Data Tools.

O aviso de amostra acompanha a meta de 50 vídeos incluídos em cada fase. A Fase 2 só pode ser considerada completa depois de 31/12/2026.

## Comentários e análise assistida

Depois de liberar o Data Tools, abra “Comentários / IA” em um vídeo incluído e importe o CSV correspondente. O vínculo usa `videoId`; linhas de outro vídeo são ignoradas. As colunas originais do CSV ficam preservadas no JSON bruto, inclusive metadados adicionais. O export de comentários inclui os campos normalizados e os metadados originais.

O painel mostra texto, IDs, data, curtidas, respostas, relação de resposta e campos de autor fornecidos pelo CSV. A quantidade de comentários informada pelo vídeo e a quantidade de linhas realmente importadas são métricas diferentes.

Edite a tarefa e o padrão JSON, gere o pedido, copie ou baixe o arquivo e envie-o à IA que estiver usando. Depois cole a resposta JSON para validar e anexar. A validação confere IDs, duplicatas, campos, tipos, opções e correspondência com o vídeo. Cada sugestão fica separada da avaliação humana. A tela humana oferece sentimento em cinco níveis, posicionamento, categorias reutilizáveis, palavras-chave, trecho literal, justificativa e sinal de conferência. Comentários sinalizados pela IA aparecem destacados em amarelo.

O aviso final acompanha a meta mínima de 5.000 comentários incluídos. Excluir um comentário ou o vídeo que o contém reduz a contagem incluída e atualiza o aviso. A interface não chama uma IA externa por conta própria; o envio à IA e a devolução do JSON são manuais.

## Relatórios e auditoria

Cada descoberta, cronômetro, decisão, importação, resposta de IA, validação humana e liberação do Data Tools gera um evento JSONL ligado ao anterior por SHA-256. O sistema também registra hashes dos dados dos candidatos e comentários. O checkpoint deve ser copiado para fora da pasta do programa para tornar alterações posteriores detectáveis.

Os dados locais ficam em `data`: banco SQLite, trilha JSONL e checkpoint. A auditoria é verificável quando comparada a uma cópia externa do checkpoint; um arquivo mantido apenas no próprio computador não oferece imutabilidade absoluta contra alguém com controle administrativo da máquina.


## Uso online e segredos

O site público precisa executar este servidor Python; GitHub Pages sozinho não executa o coletor nem as rotas de importação. Para produção, configure `POLILAMININA_ENV=production`, `POLILAMININA_ADMIN_CODE`, `POLILAMININA_DATA` apontando para armazenamento persistente e `PORT`. O código administrativo fica somente no segredo de ambiente do servidor, nunca no HTML nem no repositório.

Para gravar cada atualização da trilha no repositório, configure no servidor `POLILAMININA_GITHUB_TOKEN` com permissão de conteúdo, `POLILAMININA_GITHUB_REPOSITORY` no formato `usuario/repositorio` e opcionalmente `POLILAMININA_GITHUB_AUDIT_PATH`. A interface mostra se a última sincronização funcionou. Sem token, a auditoria fica local.

A aplicação importa os CSVs exportados pelo YouTube Data Tools; ela não autentica nem baixa comentários diretamente do Data Tools. O fluxo é liberar os IDs aprovados, exportar, coletar os comentários no Data Tools e importar o CSV correspondente.
