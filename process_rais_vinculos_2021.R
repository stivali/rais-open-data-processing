##############################################################
##            RAIS 2021 PUBLIC MICRODATA PROCESSING
##############################################################
##
## Data source: ftp://ftp.mtps.gov.br/pdet/microdados/
##
## Reads RAIS employment records in TXT format, standardizes
## variable names and types, and creates partitioned Parquet
## datasets for efficient storage and analysis.
##
## Related tutorial (in Portuguese):
## https://rpubs.com/mstivali/RAIS1
##
## Matheus Stivali
## Original version: 2023-01-06
## Revised version: 2026-11-29
##
##############################################################


library("arrow")
library("vroom")
library("tidyverse")


# Define input and output directories
dir_txt <- "D:/Data/RAIS/txt/2021/"
dir_parquet <- "D:/Data/RAIS/parquet/"

# List employment records files
vinculos2021 <- fs::dir_ls(dir_txt,
                           glob = "*RAIS_VINC*.txt")


# Inspect original variable names
# RAIS21_nomes <- vroom(file.path(dir_txt,
#                                 "RAIS_VINC_PUB_NORTE.txt"),
#                       delim = ";",
#                       col_names = TRUE,
#                       n_max = 10,
#                       locale=locale(encoding="latin1",
#                                     decimal_mark = ","))
# > colnames(RAIS21_nomes)
# [1] "Bairros SP"              "Bairros Fortaleza"       "Bairros RJ"             
# [4] "Causa Afastamento 1"     "Causa Afastamento 2"     "Causa Afastamento 3"    
# [7] "Motivo Desligamento"     "CBO Ocupação 2002"       "CNAE 2.0 Classe"        
# [10] "CNAE 95 Classe"          "Distritos SP"            "Vínculo Ativo 31/12"    
# [13] "Faixa Etária"            "Faixa Hora Contrat"      "Faixa Remun Dezem (SM)" 
# [16] "Faixa Remun Média (SM)"  "Faixa Tempo Emprego"     "Escolaridade após 2005" 
# [19] "Qtd Hora Contr"          "Idade"                   "Ind CEI Vinculado"      
# [22] "Ind Simples"             "Mês Admissão"            "Mês Desligamento"       
# [25] "Mun Trab"                "Município"               "Nacionalidade"          
# [28] "Natureza Jurídica"       "Ind Portador Defic"      "Qtd Dias Afastamento"   
# [31] "Raça Cor"                "Regiões Adm DF"          "Vl Remun Dezembro Nom"  
# [34] "Vl Remun Dezembro (SM)"  "Vl Remun Média Nom"      "Vl Remun Média (SM)"    
# [37] "CNAE 2.0 Subclasse"      "Sexo Trabalhador"        "Tamanho Estabelecimento"
# [40] "Tempo Emprego"           "Tipo Admissão"           "Tipo Estab...42"        
# [43] "Tipo Estab...43"         "Tipo Defic"              "Tipo Vínculo"           
# [46] "IBGE Subsetor"           "Vl Rem Janeiro SC"       "Vl Rem Fevereiro SC"    
# [49] "Vl Rem Março SC"         "Vl Rem Abril SC"         "Vl Rem Maio SC"         
# [52] "Vl Rem Junho SC"         "Vl Rem Julho SC"         "Vl Rem Agosto SC"       
# [55] "Vl Rem Setembro SC"      "Vl Rem Outubro SC"       "Vl Rem Novembro SC"     
# [58] "Ano Chegada Brasil"      "Ind Trab Intermitente"   "Ind Trab Parcial"    



# Define standardized variable names for RAIS 2021
var_names <- c(
  bairros_sp       = "Bairros SP",
  bairros_for      = "Bairros Fortaleza",
  bairros_rj       = "Bairros RJ",
  afast1           = "Causa Afastamento 1",
  afast2           = "Causa Afastamento 2",
  afast3           = "Causa Afastamento 3",
  mot_des          = "Motivo Desligamento",
  cbo_2002         = "CBO Ocupação 2002",
  cnae20_cl        = "CNAE 2.0 Classe",
  cnae95_cl        = "CNAE 95 Classe",
  distrito_sp      = "Distritos SP",
  va_3112          = "Vínculo Ativo 31/12",
  fx_etaria        = "Faixa Etária",
  fx_horas         = "Faixa Hora Contrat",
  fx_rem_dez_sm    = "Faixa Remun Dezem (SM)",
  fx_rem_med_sm    = "Faixa Remun Média (SM)",
  fx_tempo         = "Faixa Tempo Emprego",
  escolaridade     = "Escolaridade após 2005",
  horas_contr      = "Qtd Hora Contr",
  idade            = "Idade",
  cei              = "Ind CEI Vinculado",
  simples          = "Ind Simples",
  adm_mes          = "Mês Admissão",
  des_mes          = "Mês Desligamento",
  muni_trab        = "Mun Trab",
  muni_estab       = "Município",
  nacion           = "Nacionalidade",
  nat_jur          = "Natureza Jurídica",
  deficiente       = "Ind Portador Defic",
  afast_dias       = "Qtd Dias Afastamento",
  raca_cor         = "Raça Cor",
  regiao_adm_df    = "Regiões Adm DF",
  rem_dez          = "Vl Remun Dezembro Nom",
  rem_dez_sm       = "Vl Remun Dezembro (SM)",
  rem_media        = "Vl Remun Média Nom",
  rem_media_sm     = "Vl Remun Média (SM)",
  cnae20_subcl     = "CNAE 2.0 Subclasse",
  sexo             = "Sexo Trabalhador",
  tam_estab        = "Tamanho Estabelecimento",
  tempo_emp        = "Tempo Emprego",
  adm_tipo         = "Tipo Admissão",
  estab_tipo       = "Tipo Estab...42",
  estab_tipo_nome  = "Tipo Estab...43",
  deficiencia_tipo = "Tipo Defic",
  tipo_vinc        = "Tipo Vínculo",
  ibge_sub         = "IBGE Subsetor",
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
  intermitente     = "Ind Trab Intermitente",
  parcial          = "Ind Trab Parcial"
  )



# Define column types for RAIS 2021
var_types <- cols(
  "Bairros SP" = col_integer(),
  "Bairros Fortaleza" = col_integer(),
  "Bairros RJ" = col_integer(),
  "Causa Afastamento 1" = col_integer(),
  "Causa Afastamento 2" = col_integer(),
  "Causa Afastamento 3" = col_integer(),
  "Motivo Desligamento" = col_integer(),
  "CBO Ocupação 2002" = col_character(),
  "CNAE 2.0 Classe" = col_integer(),
  "CNAE 95 Classe" = col_integer(),
  "Distritos SP" = col_integer(),
  "Vínculo Ativo 31/12" = col_logical(),
  "Faixa Etária" = col_integer(),
  "Faixa Hora Contrat" = col_integer(),
  "Faixa Remun Dezem (SM)" = col_integer(),
  "Faixa Remun Média (SM)" = col_integer(),
  "Faixa Tempo Emprego" = col_integer(),
  "Escolaridade após 2005" = col_integer(),
  "Qtd Hora Contr" = col_integer(),
  "Idade" = col_integer(),
  "Ind CEI Vinculado" = col_logical(),
  "Ind Simples" = col_logical(),
  "Mês Admissão" = col_integer(),
  "Mês Desligamento" = col_integer(),
  "Mun Trab" = col_integer(),
  "Município" = col_integer(),
  "Nacionalidade" = col_integer(),
  "Natureza Jurídica" = col_integer(),
  "Ind Portador Defic" = col_logical(),
  "Qtd Dias Afastamento" = col_integer(),
  "Raça Cor" = col_integer(),
  "Regiões Adm DF" = col_integer(),
  "Vl Remun Dezembro Nom" = col_double(),
  "Vl Remun Dezembro (SM)" = col_double(),
  "Vl Remun Média Nom" = col_double(),
  "Vl Remun Média (SM)" = col_double(),
  "CNAE 2.0 Subclasse" = col_integer(),
  "Sexo Trabalhador" = col_integer(),
  "Tamanho Estabelecimento" = col_integer(),
  "Tempo Emprego" = col_double(),
  "Tipo Admissão" = col_integer(),
  "Tipo Estab...42" = col_integer(),
  "Tipo Estab...43" = col_character(),
  "Tipo Defic" = col_integer(),
  "Tipo Vínculo" = col_integer(),
  "IBGE Subsetor" = col_integer(),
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
  "Ind Trab Intermitente" = col_logical(),
  "Ind Trab Parcial" = col_logical()
  )


# Function to process each regional RAIS file
process_rais <- function(file) {
  
  message("Reading: ", basename(file))
  t0 <- Sys.time()
  
  temp <- vroom(file,
                delim = ";",
                locale = locale(encoding = "latin1",
                                decimal_mark = ","),
                col_names = TRUE,
                col_types = var_types,
                # Missing values in multiple forms!
                na = c("", "NA", "{ñ class}", "{\xf1 class}",
                       "0000-1", "{\xf1"),
                .name_repair = "unique")
  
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
    mutate(ano = 2021L,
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
walk(vinculos2021, process_rais)

gc()

# Inspect the resulting Parquet dataset
rais_2021 <- open_dataset(file.path(dir_parquet, 
                                    "ano=2021"),
                          format = "parquet")

glimpse(rais_2021)

sessionInfo()
