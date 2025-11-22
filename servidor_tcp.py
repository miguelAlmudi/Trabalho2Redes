import socket
import threading
import argparse
import os
import hashlib
import time
from typing import Dict, Tuple, List

# Variáveis globais para gerenciar o chat bidirecional
# Armazena {addr: client_socket}
CLIENTS_LOCK = threading.Lock()
CLIENTS: Dict[Tuple[str, int], socket.socket] = {}

def calculate_sha256(filepath: str) -> str:
    """Calcula o hash SHA-256 de um arquivo."""
    hasher = hashlib.sha256()
    # Abre o arquivo em modo binário e lê em blocos para suportar arquivos grandes
    with open(filepath, "rb") as file:
        while chunk := file.read(4096):
            hasher.update(chunk)
    return hasher.hexdigest()

def send_file_to_client(client_socket: socket.socket, filepath: str, filename: str):
    """Envia o metadado (SHA-256, tamanho) e o conteúdo do arquivo."""
    try:
        filesize = os.path.getsize(filepath)
        file_sha = calculate_sha256(filepath)
        
        # 1. Envia Metadados (STATUS|OK|filename|filesize|sha256\n)
        meta_header = f"STATUS|OK|{filename}|{filesize}|{file_sha}\n"
        client_socket.sendall(meta_header.encode())
        print(f"[THREAD {threading.current_thread().name}] Enviando META: {filename}, {filesize} bytes, SHA: {file_sha[:8]}...")

        # 2. Envia Conteúdo do Arquivo em chunks
        with open(filepath, "rb") as f:
            sent_bytes = 0
            while sent_bytes < filesize:
                bytes_to_read = min(4096, filesize - sent_bytes)
                chunk = f.read(bytes_to_read)
                if not chunk: break
                client_socket.sendall(chunk)
                sent_bytes += len(chunk)
        
        print(f"[THREAD {threading.current_thread().name}] Transferência concluída para {filename}.")
    except Exception as e:
        print(f"[THREAD {threading.current_thread().name}] Erro ao enviar arquivo: {e}")
        # Envia mensagem de erro
        error_msg = f"STATUS|ERROR|Falha na transferência: {e}\n"
        try: client_socket.sendall(error_msg.encode())
        except: pass

def handle_client(client_socket: socket.socket, client_address: Tuple[str, int], folder: str):
    """Lógica principal para a thread de cada cliente."""
    thread_name = threading.current_thread().name
    print(f"[THREAD {thread_name}] Conexão aceita de {client_address}")

    # Adiciona à lista global de clientes
    with CLIENTS_LOCK:
        CLIENTS[client_address] = client_socket

    try:
        while True:
            # Buffer para receber dados (ajuste o tamanho conforme a necessidade)
            # O TCP exige um loop para garantir que a mensagem completa seja lida
            raw_data = client_socket.recv(4096)
            if not raw_data:
                break # Conexão fechada pelo cliente

            # Simplificação: assume que cada 'mensagem' termina em '\n'
            requests = raw_data.decode().split('\n')
            
            for req in requests:
                if not req.strip(): continue # Ignora linhas vazias

                parts = req.strip().split("|")
                command = parts[0].upper()

                if command == "SAIR":
                    print(f"[THREAD {thread_name}] Cliente {client_address} solicitou SAIR.")
                    return # Sai do loop e fecha a conexão

                elif command == "ARQUIVO" and len(parts) == 2:
                    filename = parts[1]
                    filepath = os.path.join(folder, filename)
                    
                    print(f"[THREAD {thread_name}] Requisição ARQUIVO: {filename}")
                    
                    if os.path.isfile(filepath):
                        send_file_to_client(client_socket, filepath, filename)
                    else:
                        error_msg = f"STATUS|ERROR|Arquivo nao encontrado: {filename}\n"
                        client_socket.sendall(error_msg.encode())
                        print(f"[THREAD {thread_name}] ERRO: Arquivo {filename} não encontrado.")

                elif command == "CHAT" and len(parts) == 2:
                    message = parts[1]
                    print(f"[SERVIDOR CHAT <- {client_address}] {message}")
                    # Opcional: retransmitir para outros clientes ou responder

                else:
                    print(f"[THREAD {thread_name}] Comando desconhecido: {req.strip()}")
            
    except ConnectionResetError:
        print(f"[THREAD {thread_name}] Cliente {client_address} desconectado abruptamente.")
    except Exception as e:
        print(f"[THREAD {thread_name}] Erro na thread do cliente {client_address}: {e}")
    finally:
        # Limpeza
        client_socket.close()
        with CLIENTS_LOCK:
            CLIENTS.pop(client_address, None)
        print(f"[THREAD {thread_name}] Conexão com {client_address} encerrada.")

def broadcast_chat(message: str):
    """Envia uma mensagem de chat para todos os clientes ativos."""
    msg = f"CHAT_SVR|{message}\n"
    print(f"[SERVIDOR CHAT -> TODOS] {message}")
    
    with CLIENTS_LOCK:
        # Cria uma cópia da lista para iterar com segurança
        clients_copy = list(CLIENTS.values()) 
    
    for client_sock in clients_copy:
        try:
            client_sock.sendall(msg.encode())
        except Exception:
            # O socket pode ter sido fechado, ignoramos ou adicionamos lógica de remoção
            pass


def main_server():
    parser = argparse.ArgumentParser(description="Servidor TCP Multithread - Transferência de Arquivos e Chat.")
    parser.add_argument("--host", default="0.0.0.0", help="Endereço para bind (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=5006, help="Porta TCP > 1024 (default: 5006)")
    parser.add_argument("--folder", default="./shared_tcp", help="Pasta de arquivos a servir (default: ./shared_tcp)")
    args = parser.parse_args()

    os.makedirs(args.folder, exist_ok=True) # Garante pasta de arquivos

    # 1. Cria socket TCP (SOCK_STREAM)
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) # Permite reuso rápido
    server_socket.bind((args.host, args.port))
    server_socket.listen(5) # Habilita escuta (5 conexões pendentes max)

    print(f"==================================================")
    print(f"[SERVIDOR INICIADO] TCP escutando em {args.host}:{args.port}")
    print(f"[SERVIDOR INICIADO] Pasta compartilhada: {os.path.abspath(args.folder)}")
    print(f"==================================================")

    # Função para ler o console e enviar mensagens de chat
    def console_input_thread():
        while True:
            try:
                msg = input("Digite mensagem para clientes (ou 'exit'): ")
                if msg.lower() == 'exit':
                    break
                if msg:
                    broadcast_chat(msg)
            except EOFError:
                break
            except Exception as e:
                print(f"Erro na entrada do console: {e}")
                break

    # Inicia thread para gerenciar chat do console
    chat_thread = threading.Thread(target=console_input_thread, daemon=True)
    chat_thread.start()

    try:
        # Loop principal para aceitar novas conexões
        while True:
            # BLOQUEANTE: Aguarda nova conexão
            client_socket, client_address = server_socket.accept()
            # 3. Cria uma nova thread para o cliente
            client_handler = threading.Thread(
                target=handle_client, 
                args=(client_socket, client_address, args.folder),
                name=f"Client-{client_address[0]}:{client_address[1]}"
            )
            client_handler.start()

    except KeyboardInterrupt:
        print("\n[SERVIDOR] Recebido Ctrl+C. Encerrando...")
    finally:
        server_socket.close()
        # Não é necessário fechar a chat_thread, ela é daemon ou será encerrada pela KeyboardInterrupt

if __name__ == "__main__":
    main_server()