import socket
import argparse
import os
import hashlib
import threading
import time

def calculate_sha256(data: bytes) -> str:
    """Calcula o hash SHA-256 de um objeto bytes."""
    return hashlib.sha256(data).hexdigest()

def parse_server(s: str):
    """Permite especificar servidor como 'host:port' ou apenas 'host'."""
    if ":" in s:
        host, port = s.split(":")
        return host, int(port)
    return s, None

# Variável global para controlar o fluxo do programa principal (UI)
is_connected = threading.Event()

def receive_loop(sock: socket.socket, out_folder: str):
    """Thread dedicada para receber dados continuamente do servidor."""
    buffer = b"" # Buffer para armazenar dados parciais
    
    # Estados da transferência de arquivo
    transfer_state = 'IDLE'
    file_meta = {}
    
    while is_connected.is_set():
        try:
            # Recebe o máximo possível de dados
            chunk = sock.recv(4096)
            if not chunk:
                print("\n[RECV] Servidor fechou a conexão.")
                is_connected.clear()
                break

            buffer += chunk

            # Processamento de buffer: Divide por '\n' (nosso delimitador de controle)
            # Adicionamos 'and transfer_state != 'DATA'' para robustez, mas o 'break' é o principal.
            while b'\n' in buffer and transfer_state != 'DATA': 
                # Extrai a linha de controle (cabeçalho)
                header_line, remaining_buffer = buffer.split(b'\n', 1)
                buffer = remaining_buffer
                header_str = header_line.decode(errors='ignore').strip()
                
                parts = header_str.split('|')
                mtype = parts[0].upper()
                
                # Tratamento de mensagens de Controle/Chat
                if mtype in ("STATUS", "CHAT_SVR"):
                    
                    if mtype == "STATUS":
                        status = parts[1].upper()
                        if status == "OK" and len(parts) == 5:
                            # STATUS|OK|filename|filesize|sha256
                            file_meta = {
                                "filename": parts[2],
                                "filesize": int(parts[3]),
                                "file_sha": parts[4],
                                "received_data": bytearray()
                            }
                            transfer_state = 'DATA'
                            print(f"\n[RECV] Início da transferência: {file_meta['filename']} ({file_meta['filesize']} bytes).")

                            # ====================================================
                            # CORREÇÃO CRÍTICA AQUI:
                            # Saímos do loop de while b'\n' in buffer para que os bytes 
                            # binários restantes sejam processados como DADOS (abaixo).
                            # ====================================================
                            break # <--- ESSENCIAL!
                        
                        elif status == "ERROR":
                            print(f"\n[RECV] ERRO do Servidor: {'|'.join(parts[2:])}")
                            transfer_state = 'IDLE'
                        else:
                             print(f"\n[RECV] STATUS desconhecido: {header_str}")
                             transfer_state = 'IDLE'
                    
                    elif mtype == "CHAT_SVR":
                        # CHAT_SVR|message
                        print(f"\n[RECV CHAT] {parts[1]}")

                else:
                    # Esta é a linha de erro que você está vendo! 
                    # Indica que o 'while' não parou a tempo e consumiu bytes binários como cabeçalho.
                    print(f"\n[RECV] Mensagem desconhecida no cabeçalho: {header_str}")


            # -----------------------------------------------------
            # Lógica para receber o corpo do arquivo (DATA)
            # -----------------------------------------------------
            if transfer_state == 'DATA':
                bytes_needed = file_meta['filesize'] - len(file_meta['received_data'])
                bytes_to_process = min(len(buffer), bytes_needed)
                
                if bytes_to_process > 0:
                    data_chunk = buffer[:bytes_to_process]
                    file_meta['received_data'].extend(data_chunk)
                    buffer = buffer[bytes_to_process:]
                    
                    # Log de progresso
                    if len(file_meta['received_data']) % (1024*1024) < len(data_chunk): # A cada 1MB
                         print(f"[RECV DATA] {len(file_meta['received_data'])}/{file_meta['filesize']} bytes...")

                # Verifica se o arquivo está completo
                if len(file_meta['received_data']) == file_meta['filesize']:
                    transfer_state = 'IDLE'
                    received_bytes = bytes(file_meta['received_data'])
                    
                    # 1. Salvar arquivo
                    outpath = os.path.join(out_folder, file_meta['filename'])
                    with open(outpath, "wb") as f:
                        f.write(received_bytes)
                    
                    # 2. Verificar SHA-256
                    final_sha = calculate_sha256(received_bytes)
                    
                    ok = (final_sha == file_meta['file_sha'])
                    
                    print(f"\n==================================================")
                    if ok:
                        print(f"[CLIENTE] SUCESSO! Arquivo salvo em: {outpath}")
                        print(f"[CLIENTE] SHA-256 confere: {final_sha}")
                    else:
                        print(f"[CLIENTE] ATENÇÃO: SHA-256 não confere!")
                        print(f"  Esperado: {file_meta['file_sha']}")
                        print(f"  Obtido  : {final_sha}")
                        print(f"  Arquivo salvo (corrompido?) em: {outpath}")
                    print(f"==================================================")

        except Exception as e:
            if is_connected.is_set():
                print(f"\n[RECV] Erro na thread de recepção: {e}")
            is_connected.clear()
            break

def main_client():
    parser = argparse.ArgumentParser(description="Cliente TCP - Transferência de Arquivos e Chat.")
    parser.add_argument("--server", default="127.0.0.1:5006",
                        help='Endereço do servidor ou "host:port" (default: 127.0.0.1:5006)')
    parser.add_argument("--out", default="./downloads_tcp", help="Pasta de saída (default: ./downloads_tcp)")
    args = parser.parse_args()

    host, port_emb = parse_server(args.server)
    port = port_emb if port_emb else 5006 # Porta default se não especificada
    server_address = (host, port)
    
    os.makedirs(args.out, exist_ok=True) # Garante pasta de saída

    # 1. Cria socket TCP (SOCK_STREAM)
    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        # 2. Conecta ao servidor
        client_socket.connect(server_address)
        print(f"[CLIENTE] Conectado a {host}:{port}")
        is_connected.set()

        # Inicia thread de recepção (essencial para o chat)
        recv_thread = threading.Thread(target=receive_loop, args=(client_socket, args.out), daemon=True)
        recv_thread.start()

        # Loop principal (UI) para enviar comandos
        while is_connected.is_set():
            try:
                cmd = input("Comando (ARQUIVO|nome.ext, CHAT|msg, SAIR): ").strip()
                if not cmd: continue

                command_parts = cmd.split('|', 1)
                main_command = command_parts[0].upper()
                
                if main_command == "SAIR":
                    client_socket.sendall("SAIR\n".encode())
                    is_connected.clear()
                
                elif main_command in ("ARQUIVO", "CHAT"):
                    # Formato: COMMAND|payload\n
                    client_socket.sendall(f"{cmd}\n".encode())
                
                else:
                    print(f"Comando inválido: {cmd}")

            except KeyboardInterrupt:
                is_connected.clear()
            except Exception as e:
                print(f"Erro no envio de comando: {e}")
                is_connected.clear()

    except ConnectionRefusedError:
        print(f"[CLIENTE] Conexão recusada. O servidor está ativo em {host}:{port}?")
    except Exception as e:
        print(f"[CLIENTE] Erro de conexão: {e}")
    finally:
        is_connected.clear()
        client_socket.close()
        print("[CLIENTE] Programa encerrado.")


if __name__ == "__main__":
    main_client()