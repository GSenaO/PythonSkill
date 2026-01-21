import yfinance as yf
import pandas as pd
import sqlite3
import logging
from datetime import datetime

# Configuração de Logs (Para parecer profissional, sempre logue o que acontece)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class MarketDataPipeline:
    def __init__(self, tickers, db_name="mercado_financeiro.db"):
        """
        Inicializa o pipeline.
        :param tickers: Lista de códigos das ações (ex: ['PETR4.SA', 'VALE3.SA'])
        :param db_name: Nome do arquivo do banco de dados SQLite
        """
        self.tickers = tickers
        self.db_name = db_name
        self.conn = None

    def connect_db(self):
        """Cria conexão com o banco de dados SQLite."""
        try:
            self.conn = sqlite3.connect(self.db_name)
            logging.info(f"Conectado ao banco de dados: {self.db_name}")
        except Exception as e:
            logging.error(f"Erro ao conectar ao banco: {e}")

    def fetch_data(self, period="2y"):
        """
        Baixa dados históricos do Yahoo Finance em lote (Bulk).
        """
        logging.info(f"Iniciando download de {len(self.tickers)} ativos para o período de {period}...")
        
        try:
            # O group_by='ticker' facilita a manipulação posterior
            data = yf.download(self.tickers, period=period, group_by='ticker', auto_adjust=True)
            
            if data.empty:
                logging.warning("Nenhum dado foi retornado. Verifique os Tickers ou sua conexão.")
                return None
            
            logging.info("Download concluído com sucesso.")
            return data
        except Exception as e:
            logging.error(f"Erro na extração dos dados: {e}")
            return None

    def transform_data(self, raw_data):
        """
        Transforma o dado 'Wide' (colunas lado a lado) em 'Long' (tabela vertical)
        e adiciona indicadores técnicos (Médias Móveis).
        """
        logging.info("Iniciando transformação e enriquecimento dos dados...")
        
        all_data = []

        # Como baixamos agrupado por ticker, precisamos iterar para organizar
        for ticker in self.tickers:
            try:
                # Seleciona apenas os dados deste ticker específico
                df_ticker = raw_data[ticker].copy()
                
                # Remove linhas vazias
                df_ticker.dropna(inplace=True)

                if df_ticker.empty:
                    continue

                # --- AQUI ENTRA A MÃO DO ANALISTA (Feature Engineering) ---
                # 1. Criar coluna do Ticker
                df_ticker['Ticker'] = ticker
                
                # 2. Calcular Retorno Diário (%)
                df_ticker['Retorno_Diario'] = df_ticker['Close'].pct_change()
                
                # 3. Média Móvel de 20 dias (Curto Prazo)
                df_ticker['SMA_20'] = df_ticker['Close'].rolling(window=20).mean()
                
                # 4. Média Móvel de 200 dias (Tendência Longa)
                df_ticker['SMA_200'] = df_ticker['Close'].rolling(window=200).mean()

                # Resetar o index para que a Data vire uma coluna
                df_ticker.reset_index(inplace=True)
                
                # Adiciona na lista final
                all_data.append(df_ticker)
            
            except KeyError:
                logging.warning(f"Dados não encontrados no DataFrame para: {ticker}")

        if not all_data:
            return pd.DataFrame()

        # Junta tudo em um único DataFrame gigante
        final_df = pd.concat(all_data)
        
        # Seleciona e renomeia colunas finais para o Banco
        cols_finais = ['Date', 'Ticker', 'Close', 'Volume', 'Retorno_Diario', 'SMA_20', 'SMA_200']
        final_df = final_df[cols_finais]
        final_df.columns = ['Data', 'Ticker', 'Preco_Fechamento', 'Volume', 'Retorno_Pct', 'Media_Movel_20', 'Media_Movel_200']
        
        logging.info(f"Transformação concluída. Total de linhas processadas: {len(final_df)}")
        return final_df

    def load_to_db(self, df, table_name="historico_precos"):
        """Salva o DataFrame tratado no SQL."""
        if self.conn is None:
            self.connect_db()
        
        try:
            logging.info(f"Salvando dados na tabela '{table_name}'...")
            # if_exists='replace' recria a tabela. Use 'append' para adicionar dados novos.
            df.to_sql(table_name, self.conn, if_exists='replace', index=False)
            logging.info("Carga no banco de dados realizada com sucesso!")
        except Exception as e:
            logging.error(f"Erro ao salvar no banco: {e}")
        finally:
            self.conn.close()

    def run(self):
        """Executa o pipeline completo."""
        raw = self.fetch_data()
        if raw is not None:
            processed = self.transform_data(raw)
            if not processed.empty:
                self.load_to_db(processed)
                print("\n--- Pipeline Finalizado! Dados prontos no SQLite. ---")
                print(processed.head()) # Mostra uma prévia

# --- EXECUÇÃO DO PROJETO ---
if __name__ == "__main__":
    # Lista de ativos para monitorar (IBOV + Blue Chips + Dólar)
    meus_ativos = ['^BVSP', 'PETR4.SA', 'VALE3.SA', 'ITUB4.SA', 'WEGE3.SA', 'MGLU3.SA']
    
    # Instancia e roda
    pipeline = MarketDataPipeline(tickers=meus_ativos)
    pipeline.run()