##############################################################
##            RAIS 2025 PUBLIC MICRODATA PROCESSING
##############################################################
##
## Data source: ftp://ftp.mtps.gov.br/pdet/microdados/
##
## Reads RAIS employment records in COMT format, standardizes
## variable names and types, and creates partitioned Parquet
## datasets for efficient storage and analysis.
##
## Related tutorial (in Portuguese):
## https://rpubs.com/mstivali/RAIS1
##
## Matheus Stivali - Version 1: 29/11/2026
##
##############################################################


library("arrow")
library("vroom")
library("tidyverse")


# Define input and output directories
dir_comt <- "D:/Data/RAIS/txt/2025/"
dir_parquet <- "D:/Data/RAIS/parquet/"

# List employment records files
vinculos2025 <- fs::dir_ls(dir_comt,
                           glob = "*RAIS_VINC*.COMT")


# Inspect original variable names
# RAIS25_nomes <- vroom(file.path(dir_comt,
#                                 "RAIS_VINC_PUB_NORTE.COMT"),
#                       delim = ",",
#                       col_names = TRUE,
#                       n_max = 10,
#                       locale=locale(encoding="latin1",
#                                     decimal_mark = "."))
# > colnames(RAIS25_nomes)
# [1] "Bairros SP - Código"                              
# [2] "Bairros Fortaleza - Código"                       
# [3] "Bairros RJ - Código"                              
# [4] "Causa Afastamento 1 - Código"                     
# [5] "Causa Afastamento 2 - Código"                     
# [6] "Causa Afastamento 3 - Código"                     
# [7] "Motivo Desligamento - Código"                     
# [8] "CBO 2002 Ocupação - Código"                       
# [9] "CNAE 2.0 Classe - Código"                         
# [10] "CNAE 95 Classe - Código"                          
# [11] "Distritos SP - Código"                            
# [12] "Ind Vínculo Ativo 31/12 - Código"                 
# [13] "Faixa Etária - Código"                            
# [14] "Faixa Rem Média (SM) - Código"                    
# [15] "Faixa Hora Contrat - Código"                      
# [16] "Faixa Rem Dez (SM) - Código"                      
# [17] "Faixa Tempo Emprego - Código"                     
# [18] "Escolaridade Após 2005 - Código"                  
# [19] "Qtd Hora Contr"                                   
# [20] "Idade"                                            
# [21] "Ind CEI Vinculado - Código"                       
# [22] "Ind Estabelecimento Participante SIMPLES - Código"
# [23] "Mês Admissão - Código"                            
# [24] "Mês Desligamento - Código"                        
# [25] "Município Trab - Código"                          
# [26] "Município - Código"                               
# [27] "Nacionalidade - Código"                           
# [28] "Natureza Jurídica - Código"                       
# [29] "Ind Portador Defic - Código"                      
# [30] "Qtd Dias Afastamento"                             
# [31] "Raça Cor - Código"                                
# [32] "Região Adm DF - Código"                           
# [33] "Vl Rem Dezembro Nom"                              
# [34] "Vl Rem Dezembro (SM)"                             
# [35] "Vl Rem Média Nom"                                 
# [36] "Vl Rem Média (SM)"                                
# [37] "CNAE 2.0 Subclasse - Codigo"                      
# [38] "Sexo - Código"                                    
# [39] "Tamanho Estabelecimento - Código"                 
# [40] "Tempo Emprego"                                    
# [41] "Tipo Admissão Trabalhador - Código"               
# [42] "Tipo Estabelecimento - Código"                    
# [43] "Tipo Estabelecimento - Nome"                      
# [44] "Tipo Deficiência - Código"                        
# [45] "Tipo Vínculo - Código"                            
# [46] "IBGE Subsetor - Código"                           
# [47] "Vl Rem Janeiro SC"                                
# [48] "Vl Rem Fevereiro SC"                              
# [49] "Vl Rem Março SC"                                  
# [50] "Vl Rem Abril SC"                                  
# [51] "Vl Rem Maio SC"                                   
# [52] "Vl Rem Junho SC"                                  
# [53] "Vl Rem Julho SC"                                  
# [54] "Vl Rem Agosto SC"                                 
# [55] "Vl Rem Setembro SC"                               
# [56] "Vl Rem Outubro SC"                                
# [57] "Vl Rem Novembro SC"                               
# [58] "Ano Chegada Brasil"                               
# [59] "Ind Trabalho Intermitente - Código"               
# [60] "Ind Trabalho Parcial - Código"                    
# [61] "Ind Vínculo Abandonado - Código"                  
# [62] "Categoria Trabalhador - Código"    


# Define standardized variable names for RAIS 2025
var_names <- c(
  bairros_sp       = "Bairros SP - Código",
  bairros_for      = "Bairros Fortaleza - Código",
  bairros_rj       = "Bairros RJ - Código",
  afast1           = "Causa Afastamento 1 - Código",
  afast2           = "Causa Afastamento 2 - Código",
  afast3           = "Causa Afastamento 3 - Código",
  mot_des          = "Motivo Desligamento - Código",
  cbo_2002         = "CBO 2002 Ocupação - Código",
  cnae20_cl        = "CNAE 2.0 Classe - Código",
  cnae95_cl        = "CNAE 95 Classe - Código",
  distrito_sp      = "Distritos SP - Código",
  va_3112          = "Ind Vínculo Ativo 31/12 - Código",
  fx_etaria        = "Faixa Etária - Código",
  fx_rem_med_sm    = "Faixa Rem Média (SM) - Código",
  fx_horas         = "Faixa Hora Contrat - Código",
  fx_rem_dez_sm    = "Faixa Rem Dez (SM) - Código",
  fx_tempo         = "Faixa Tempo Emprego - Código",
  escolaridade     = "Escolaridade Após 2005 - Código",
  horas_contr      = "Qtd Hora Contr",
  idade            = "Idade",
  cei              = "Ind CEI Vinculado - Código",
  simples          = "Ind Estabelecimento Participante SIMPLES - Código",
  adm_mes          = "Mês Admissão - Código",
  des_mes          = "Mês Desligamento - Código",
  muni_trab        = "Município Trab - Código",
  muni_estab       = "Município - Código",
  nacion           = "Nacionalidade - Código",
  nat_jur          = "Natureza Jurídica - Código",
  deficiente       = "Ind Portador Defic - Código",
  afast_dias       = "Qtd Dias Afastamento",
  raca_cor         = "Raça Cor - Código",
  regiao_adm_df    = "Região Adm DF - Código",
  rem_dez          = "Vl Rem Dezembro Nom",
  rem_dez_sm       = "Vl Rem Dezembro (SM)",
  rem_media        = "Vl Rem Média Nom",
  rem_media_sm     = "Vl Rem Média (SM)",
  cnae20_subcl     = "CNAE 2.0 Subclasse - Codigo",
  sexo             = "Sexo - Código",
  tam_estab        = "Tamanho Estabelecimento - Código",
  tempo_emp        = "Tempo Emprego",
  adm_tipo         = "Tipo Admissão Trabalhador - Código",
  estab_tipo       = "Tipo Estabelecimento - Código",
  estab_tipo_nome  = "Tipo Estabelecimento - Nome",
  deficiencia_tipo = "Tipo Deficiência - Código",
  tipo_vinc        = "Tipo Vínculo - Código",
  ibge_sub         = "IBGE Subsetor - Código",
  rem_jan          = "Vl Rem Janeiro SC",
  rem_fev          = "Vl Rem Fevereiro SC",
  rem_mar          = "Vl Rem Março SC",
  rem_abr          = "Vl Rem Abril SC",
  rem_mai          = "Vl Rem Maio SC",
  rem_jun          = "Vl Rem Junho SC",
  rem_jul          = "Vl Rem Julho SC",
  rem_ago          = "Vl Rem Agosto SC",
  rem_set          = "Vl Rem Setembro SC",
  rem_out          = "Vl Rem Outubro SC",
  rem_nov          = "Vl Rem Novembro SC",
  ano_br           = "Ano Chegada Brasil",
  intermitente     = "Ind Trabalho Intermitente - Código",
  parcial          = "Ind Trabalho Parcial - Código",
  abandono         = "Ind Vínculo Abandonado - Código",
  cat_trab         = "Categoria Trabalhador - Código"
  )


# Define column types for RAIS 2025
var_types <- cols(
  "Bairros SP - Código" = col_integer(),
  "Bairros Fortaleza - Código" = col_integer(),
  "Bairros RJ - Código" = col_integer(),
  "Causa Afastamento 1 - Código" = col_integer(),
  "Causa Afastamento 2 - Código" = col_integer(),
  "Causa Afastamento 3 - Código" = col_integer(),
  "Motivo Desligamento - Código" = col_integer(),
  "CBO 2002 Ocupação - Código" = col_character(),
  "CNAE 2.0 Classe - Código" = col_integer(),
  "CNAE 95 Classe - Código" = col_integer(),
  "Distritos SP - Código" = col_integer(),
  "Ind Vínculo Ativo 31/12 - Código" = col_logical(),
  "Faixa Etária - Código" = col_integer(),
  "Faixa Rem Média (SM) - Código" = col_integer(),
  "Faixa Hora Contrat - Código" = col_integer(),
  "Faixa Rem Dez (SM) - Código" = col_integer(),
  "Faixa Tempo Emprego - Código" = col_integer(),
  "Escolaridade Após 2005 - Código" = col_integer(),
  "Qtd Hora Contr" = col_integer(),
  "Idade" = col_integer(),
  "Ind CEI Vinculado - Código" = col_logical(),
  "Ind Estabelecimento Participante SIMPLES - Código" = col_logical(),
  "Mês Admissão - Código" = col_integer(),
  "Mês Desligamento - Código" = col_integer(),
  "Município Trab - Código" = col_integer(),
  "Município - Código" = col_integer(),
  "Nacionalidade - Código" = col_integer(),
  "Natureza Jurídica - Código" = col_integer(),
  "Ind Portador Defic - Código" = col_logical(),
  "Qtd Dias Afastamento" = col_integer(),
  "Raça Cor - Código" = col_integer(),
  "Região Adm DF - Código" = col_integer(),
  "Vl Rem Dezembro Nom" = col_double(),
  "Vl Rem Dezembro (SM)" = col_double(),
  "Vl Rem Média Nom" = col_double(),
  "Vl Rem Média (SM)" = col_double(),
  "CNAE 2.0 Subclasse - Codigo" = col_integer(),
  "Sexo - Código" = col_integer(),
  "Tamanho Estabelecimento - Código" = col_integer(),
  "Tempo Emprego" = col_double(),
  "Tipo Admissão Trabalhador - Código" = col_integer(),
  "Tipo Estabelecimento - Código" = col_integer(),
  "Tipo Estabelecimento - Nome" = col_character(),
  "Tipo Deficiência - Código" = col_integer(),
  "Tipo Vínculo - Código" = col_integer(),
  "IBGE Subsetor - Código" = col_integer(),
  "Vl Rem Janeiro SC" = col_double(),
  "Vl Rem Fevereiro SC" = col_double(),
  "Vl Rem Março SC" = col_double(),
  "Vl Rem Abril SC" = col_double(),
  "Vl Rem Maio SC" = col_double(),
  "Vl Rem Junho SC" = col_double(),
  "Vl Rem Julho SC" = col_double(),
  "Vl Rem Agosto SC" = col_double(),
  "Vl Rem Setembro SC" = col_double(),
  "Vl Rem Outubro SC" = col_double(),
  "Vl Rem Novembro SC" = col_double(),
  "Ano Chegada Brasil" = col_integer(),
  "Ind Trabalho Intermitente - Código" = col_logical(),
  "Ind Trabalho Parcial - Código" = col_logical(),
  "Ind Vínculo Abandonado - Código" = col_logical(),
  "Categoria Trabalhador - Código" = col_integer()
)


# Function to process each regional RAIS file
process_rais <- function(file) {
  
  message("Reading: ", basename(file))
  t0 <- Sys.time()
  
  temp <- vroom(file,
                delim = ",",
                locale = locale(encoding = "latin1",
                                decimal_mark = "."),
                col_names = TRUE,
                col_types = var_types,
                # Missing values in multiple forms!
                na = c("", "NA", "{ñ class}", "{\xf1 class}",
                       "0000-1", "{\xf1"))
  
  # Check for parsing problems
  prob <- vroom::problems(temp)
  
  if (nrow(prob) > 0) {
    print(prob)
    stop("Parsing problems detected in: ", basename(file))
  }
  
  temp <- temp %>%
    # Standardize variable names
    rename(all_of(var_names)) %>%
    # Create year and state identifiers
    mutate(ano = 2025L,
           uf = muni_estab %/% 10000L) %>%
    # Reordering columns
    relocate(ano, va_3112, uf, muni_estab, 
             sexo, raca_cor, tipo_vinc) %>%
    # Sort observations to improve compression
    # and potentially improve query performance
    arrange(va_3112, 
            uf, 
            muni_estab, 
            sexo, 
            raca_cor)
  
  
  # Write partitioned Parquet dataset
  temp %>%
    group_by(ano, va_3112, uf) %>%
    
    write_dataset(path = dir_parquet,
                  format = "parquet",
                  compression = "gzip",
                  compression_level = 9)
  
  rm(temp, prob)
  
  gc()
  
  message(
    "OK in ",
    round(difftime(Sys.time(), t0, units = "secs"), 1),
    " s"
  )
  
  invisible(NULL)
}


# Process all regional files
walk(vinculos2025, process_rais)

gc()

# Inspect the resulting Parquet dataset
rais_2025 <- open_dataset("D:/Data/RAIS/parquet/ano=2025",
                          format = "parquet")

glimpse(rais_2025)

sessionInfo()
