import socket
import threading
import time
import sys


# ============================================================
# CONFIGURAZIONE DEI NODI
# ============================================================

NODI = {
    1: ("127.0.0.1", 5001),
    2: ("127.0.0.1", 5002),
    3: ("127.0.0.1", 5003),
    4: ("127.0.0.1", 5004),
    5: ("127.0.0.1", 5005)
}

TIMEOUT_RISPOSTA = 3
TIMEOUT_COORDINATOR = 5


# ============================================================
# CLASSE NODO
# ============================================================

class Nodo:

    def __init__(self, identificativo):

        self.id = identificativo
        self.host, self.porta = NODI[self.id]

        self.coordinatore = None
        self.elezione_in_corso = False
        self.running = True

        # Gestione delle elezioni
        self.contatore_elezioni = 0
        self.elezione_corrente = None

        # Gestione del monitoraggio
        self.monitoraggio_attivo = True
        self.intervallo_monitoraggio = 2
        self.contatore_monitoraggio = 0

        self.coordinatore_verificato = None
        self.token_monitoraggio_corrente = None

        # Eventi di sincronizzazione
        self.risposta_ricevuta = threading.Event()
        self.evento_coordinatore = threading.Event()
        self.risposta_monitoraggio = threading.Event()

        # Lock
        self.lock = threading.Lock()
        self.election_lock = threading.Lock()

        self.server_socket = None


    # ========================================================
    # LOG
    # ========================================================

    def log(self, messaggio):

        timestamp = time.strftime("%H:%M:%S")

        print(
            f"[{timestamp}] [P{self.id}] {messaggio}",
            flush=True
        )


    # ========================================================
    # INVIO MESSAGGI TCP
    # ========================================================

    def invia_messaggio(self, destinatario, messaggio, token=None):

        host, porta = NODI[destinatario]

        contenuto = f"{messaggio}|{self.id}"

        if token is not None:
            contenuto += f"|{token}"

        try:

            with socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM
            ) as client:

                client.settimeout(TIMEOUT_RISPOSTA)

                client.connect((host, porta))

                client.sendall(
                    contenuto.encode("utf-8")
                )

                self.log(
                    f"Invio {messaggio} a P{destinatario}"
                )

                return True

        except (socket.timeout, ConnectionRefusedError, OSError):

            self.log(
                f"P{destinatario} non raggiungibile."
            )

            return False


    # ========================================================
    # SERVER TCP
    # ========================================================

    def avvia_server(self):

        self.server_socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )

        self.server_socket.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR,
            1
        )

        self.server_socket.bind(
            (self.host, self.porta)
        )

        self.server_socket.listen()

        self.server_socket.settimeout(1)

        self.log(
            f"Server TCP attivo su {self.host}:{self.porta}"
        )

        thread = threading.Thread(
            target=self.ascolta_messaggi,
            daemon=True
        )

        thread.start()


    def ascolta_messaggi(self):

        while self.running:

            try:

                connessione, indirizzo = (
                    self.server_socket.accept()
                )

                with connessione:

                    dati = connessione.recv(1024)

                    if dati:

                        messaggio = dati.decode(
                            "utf-8"
                        ).strip()

                        self.log(
                            f"Ricevuto {messaggio} "
                            f"da {indirizzo}"
                        )

                        self.gestisci_messaggio(
                            messaggio
                        )

            except socket.timeout:

                continue

            except OSError:

                if self.running:

                    self.log(
                        "Errore durante l'ascolto TCP."
                    )

                break


    # ========================================================
    # GESTIONE DEI MESSAGGI RICEVUTI
    # ========================================================

    def gestisci_messaggio(self, messaggio):

        try:

            parti = messaggio.split("|")

            if len(parti) not in (2, 3):
                raise ValueError

            tipo = parti[0]
            mittente = int(parti[1])

            token = (
                parti[2]
                if len(parti) == 3
                else None
            )

            if (
                mittente not in NODI
                or mittente == self.id
            ):
                raise ValueError

        except ValueError:

            self.log(
                "Messaggio ricevuto non valido."
            )

            return


        # ----------------------------------------------------
        # MESSAGGIO ELECTION
        # ----------------------------------------------------

        if tipo == "ELECTION":

            # Controllo di disponibilità del coordinatore

            if (
                token is not None
                and token.startswith("MONITOR:")
            ):

                with self.lock:

                    sono_coordinatore = (
                        self.coordinatore == self.id
                    )

                if sono_coordinatore:

                    self.log(
                        f"Richiesta di verifica ricevuta "
                        f"da P{mittente}."
                    )

                    self.invia_messaggio(
                        mittente,
                        "ANSWER",
                        token
                    )

                return


            # Normale procedura Bully

            if mittente < self.id:

                self.log(
                    f"P{mittente} ha avviato un'elezione."
                )

                self.invia_messaggio(
                    mittente,
                    "ANSWER",
                    token
                )

                with self.lock:

                    coordinatore_attivo = (
                        self.coordinatore == self.id
                    )

                    elezione_attiva = (
                        self.elezione_in_corso
                    )

                if coordinatore_attivo:

                    self.invia_messaggio(
                        mittente,
                        "COORDINATOR"
                    )

                elif not elezione_attiva:

                    thread = threading.Thread(
                        target=self.avvia_elezione,
                        daemon=True
                    )

                    thread.start()


        # ----------------------------------------------------
        # MESSAGGIO ANSWER
        # ----------------------------------------------------

        elif tipo == "ANSWER":

            if mittente <= self.id:
                return

            self.log(
                f"P{mittente} conferma di essere attivo."
            )

            # Risposta al monitoraggio

            if (
                token is not None
                and token == self.token_monitoraggio_corrente
                and mittente == self.coordinatore_verificato
            ):

                self.risposta_monitoraggio.set()

            # Risposta a una procedura di elezione

            elif (
                token is not None
                and token == self.elezione_corrente
            ):

                self.risposta_ricevuta.set()


        # ----------------------------------------------------
        # MESSAGGIO COORDINATOR
        # ----------------------------------------------------

        elif tipo == "COORDINATOR":

            if mittente > self.id:

                with self.lock:

                    self.coordinatore = mittente
                    self.elezione_in_corso = False

                self.evento_coordinatore.set()

                self.log(
                    f"P{mittente} è il nuovo coordinatore."
                )


        else:

            self.log(
                f"Tipo di messaggio sconosciuto: {tipo}"
            )


    # ========================================================
    # ALGORITMO BULLY: PROCEDURA DI ELEZIONE
    # ========================================================

    def avvia_elezione(self):

        if not self.election_lock.acquire(
            blocking=False
        ):

            self.log(
                "Un'elezione è già in esecuzione."
            )

            return

        try:

            with self.lock:

                if not self.running:
                    return

                if self.coordinatore == self.id:

                    self.log(
                        "Sono già il coordinatore."
                    )

                    return

                self.elezione_in_corso = True

            self.log(
                "Avvio di una nuova elezione."
            )

            self.evento_coordinatore.clear()

            # Individuo i nodi con ID superiore

            nodi_superiori = [
                nodo_id
                for nodo_id in NODI
                if nodo_id > self.id
            ]

            # Se non esistono nodi superiori,
            # questo processo diventa coordinatore.

            if not nodi_superiori:

                self.log(
                    "Non esistono nodi superiori."
                )

                self.proclama_coordinatore()

                return


            # Ripeto l'elezione se non ricevo COORDINATOR

            while self.running:

                with self.lock:

                    self.contatore_elezioni += 1

                    token = (
                        f"{self.id}-"
                        f"{self.contatore_elezioni}"
                    )

                    self.elezione_corrente = token

                self.risposta_ricevuta.clear()

                # Invio ELECTION a tutti i nodi superiori

                for nodo_id in nodi_superiori:

                    if not self.running:
                        return

                    self.invia_messaggio(
                        nodo_id,
                        "ELECTION",
                        token
                    )

                self.log(
                    f"Attendo risposte ANSWER per "
                    f"{TIMEOUT_RISPOSTA} secondi."
                )

                # Attendo almeno una risposta

                risposta = self.risposta_ricevuta.wait(
                    TIMEOUT_RISPOSTA
                )

                if self.evento_coordinatore.is_set():
                    return

                # Nessun nodo superiore ha risposto

                if not risposta:

                    self.log(
                        "Timeout ANSWER: nessun processo "
                        "superiore ha risposto."
                    )

                    self.proclama_coordinatore()

                    return

                # Almeno un nodo superiore è attivo

                self.log(
                    "Ricevuto ANSWER. "
                    "Attendo il messaggio COORDINATOR."
                )

                coordinatore_ricevuto = (
                    self.evento_coordinatore.wait(
                        TIMEOUT_COORDINATOR
                    )
                )

                if coordinatore_ricevuto:

                    self.log(
                        f"Elezione terminata. "
                        f"Coordinatore: P{self.coordinatore}."
                    )

                    return

                # Nessun COORDINATOR entro T'

                self.log(
                    "Timeout COORDINATOR scaduto. "
                    "Ripeto la procedura di elezione."
                )


        finally:

            with self.lock:

                self.elezione_in_corso = False

            self.election_lock.release()


    # ========================================================
    # PROCLAMAZIONE DEL COORDINATORE
    # ========================================================

    def proclama_coordinatore(self):

        with self.lock:

            self.coordinatore = self.id
            self.elezione_in_corso = False

        self.evento_coordinatore.set()

        self.log(
            "Mi proclamo nuovo coordinatore!"
        )

        # Comunico il risultato ai nodi inferiori

        for nodo_id in NODI:

            if nodo_id < self.id:

                self.invia_messaggio(
                    nodo_id,
                    "COORDINATOR"
                )


    # ========================================================
    # MONITORAGGIO DEL COORDINATORE
    # ========================================================

    def monitora_coordinatore(self):

        while (
            self.running
            and self.monitoraggio_attivo
        ):

            time.sleep(
                self.intervallo_monitoraggio
            )

            with self.lock:

                coordinatore = self.coordinatore
                elezione_attiva = self.elezione_in_corso

            # Non eseguo controlli durante un'elezione

            if (
                coordinatore is None
                or coordinatore == self.id
                or elezione_attiva
            ):

                continue

            self.contatore_monitoraggio += 1

            token = (
                f"MONITOR:{self.id}-"
                f"{self.contatore_monitoraggio}"
            )

            self.coordinatore_verificato = coordinatore
            self.token_monitoraggio_corrente = token

            self.risposta_monitoraggio.clear()

            self.log(
                f"Verifico la disponibilità "
                f"di P{coordinatore}."
            )

            inviato = self.invia_messaggio(
                coordinatore,
                "ELECTION",
                token
            )

            if inviato:

                risposta = self.risposta_monitoraggio.wait(
                    TIMEOUT_RISPOSTA
                )

            else:

                risposta = False

            if not self.running:
                break

            if not risposta:

                with self.lock:

                    # Verifico che il coordinatore
                    # non sia cambiato nel frattempo.

                    if self.coordinatore != coordinatore:
                        continue

                    self.coordinatore = None

                    if self.elezione_in_corso:
                        continue

                self.log(
                    f"Timeout: P{coordinatore} non risponde. "
                    "Avvio una nuova elezione."
                )

                thread = threading.Thread(
                    target=self.avvia_elezione,
                    daemon=True
                )

                thread.start()


    # ========================================================
    # AVVIO DEL PROCESSO
    # ========================================================

    def avvia(self):

        self.log(
            "Avvio del processo."
        )

        self.avvia_server()

        thread_monitoraggio = threading.Thread(
            target=self.monitora_coordinatore,
            daemon=True
        )

        thread_monitoraggio.start()

        self.log(
            "Nodo pronto. In attesa di comandi."
        )

        try:

            while self.running:

                comando = input(
                    f"P{self.id} - Comando "
                    "(e=elezione, q=uscita): "
                ).strip().lower()

                if comando == "e":

                    thread = threading.Thread(
                        target=self.avvia_elezione,
                        daemon=True
                    )

                    thread.start()

                elif comando == "q":

                    self.ferma()

                    break

                else:

                    self.log(
                        "Comando non riconosciuto."
                    )

        except KeyboardInterrupt:

            self.ferma()


    # ========================================================
    # ARRESTO DEL PROCESSO
    # ========================================================

    def ferma(self):

        self.running = False
        self.monitoraggio_attivo = False

        self.risposta_ricevuta.set()
        self.risposta_monitoraggio.set()
        self.evento_coordinatore.set()

        if self.server_socket:

            self.server_socket.close()

        self.log(
            "Processo arrestato."
        )


# ============================================================
# PROGRAMMA PRINCIPALE
# ============================================================

if __name__ == "__main__":

    if len(sys.argv) != 2:

        print(
            "Utilizzo: python Node.py <ID>"
        )

        sys.exit(1)

    try:

        identificativo = int(sys.argv[1])

        if identificativo not in NODI:
            raise ValueError

    except ValueError:

        print(
            "Errore: ID non valido. "
            "Utilizzare un valore da 1 a 5."
        )

        sys.exit(1)

    nodo = Nodo(identificativo)

    nodo.avvia()
