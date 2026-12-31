"""A stand-in for a Wayland compositor: only its clipboard, and strict about the protocol."""
import os
import socket
import struct
import threading

from clipstream.wayland import Args, message

EXT, WLR = "ext_data_control_manager_v1", "zwlr_data_control_manager_v1"
FIRST_OFFER = 0xFF000000


class _Client:
    def __init__(self, sock):
        self.sock = sock
        self.objects = {1: "display"}
        self.highest = 1            # id it has used
        self.offers = 0
        self.types = {}             # source -> what it offers

    def send(self, *event, fd=None):
        try:
            if fd is None:
                self.sock.sendall(message(*event))
            else:
                socket.send_fds(self.sock, [message(*event)], [fd])
        except OSError:
            pass  # it has gone


class Compositor:
    """``held`` is what is on the clipboard: (types, what writes it to a pipe, its owner)."""

    def __init__(self, folder, interfaces=("wl_seat", EXT)):
        self.path = os.path.join(folder, "wayland")
        self.interfaces = interfaces
        self.silent = False         # it hangs
        self.held = None
        self.clients = []
        self.lock = threading.RLock()
        self.listener = socket.socket(socket.AF_UNIX)
        self.listener.bind(self.path)
        self.listener.listen()
        threading.Thread(target=self._accept, daemon=True).start()

    def stop(self):
        self.listener.shutdown(socket.SHUT_RDWR)
        self.listener.close()
        os.unlink(self.path)
        for client in list(self.clients):  # each is removed as its thread ends
            client.sock.shutdown(socket.SHUT_RDWR)

    # -- as other programs use it
    def copy(self, data, types=("text/plain",)):
        """``data``: bytes, or a function that gets the type and the pipe. None: nothing."""
        def write(kind, fd):
            if callable(data):
                return data(kind, fd)
            with open(fd, "wb") as pipe:
                pipe.write(data)
        self._replace(None if data is None else (types, write, None))

    def paste(self, kind="text/plain"):
        """-> the pipe to read it from"""
        source, sink = os.pipe()
        with self.lock:
            self.held[1](kind, sink)
        return open(source, "rb")

    def primary(self, types):
        """Something is selected with the mouse."""
        with self.lock:
            for client in self.clients:
                self._offer(client, types, 3)

    # -- the protocol
    def _accept(self):
        while True:
            try:
                sock, _ = self.listener.accept()
            except OSError:
                return
            client = _Client(sock)
            self.clients.append(client)
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client):
        data, fds = b"", []
        try:
            while True:
                more, new, _, _ = socket.recv_fds(client.sock, 4096, 10)
                if not more:
                    break
                data, fds = data + more, fds + new
                while len(data) >= 8:
                    obj, head = struct.unpack_from("=II", data)
                    size = head >> 16
                    if len(data) < size:
                        break
                    if not self.silent:
                        with self.lock:
                            self._on_request(client, obj, head & 0xFFFF, Args(data[8:size]), fds)
                    data = data[size:]
        except (OSError, AssertionError, KeyError) as e:
            client.send(1, 0, 1, 0, f"invalid: {e!r}")
        with self.lock:
            self.clients.remove(client)
            if self.held and self.held[2] and self.held[2][0] is client:
                self._replace(None)
        client.sock.close()

    def _new(self, client, new, kind):
        assert new not in client.objects and new <= client.highest + 1, f"id {new}"
        client.highest = max(new, client.highest)
        client.objects[new] = kind

    def _delete(self, client, obj):
        del client.objects[obj]
        client.send(1, 1, obj)

    def _on_request(self, client, obj, request, args, fds):
        do = client.objects[obj], request
        if do == ("display", 0):
            done = args.number()
            self._new(client, done, "callback")
            client.send(done, 0, 0)
            self._delete(client, done)
        elif do == ("display", 1):
            self._new(client, args.number(), "registry")
            for i, interface in enumerate(self.interfaces):
                client.send(2, 0, 70 + i, interface, 9)
        elif do == ("registry", 0):
            name, interface, version = args.number(), args.text(), args.number()
            assert self.interfaces[name - 70] == interface and version == 1
            self._new(client, args.number(), "seat" if interface == "wl_seat" else "manager")
        elif do == ("manager", 0):
            source = args.number()
            self._new(client, source, "source")
            client.types[source] = []
        elif do == ("manager", 1):
            self._new(client, args.number(), "device")
            assert client.objects[args.number()] == "seat"
            self._show(client)
        elif do == ("device", 0):
            source = args.number()
            assert client.objects[source] == "source"

            def write(kind, fd):
                assert kind in client.types[source]
                client.send(source, 0, kind, fd=fd)
                os.close(fd)
            self._replace((client.types[source], write, (client, source)))
        elif do == ("source", 0):
            client.types[obj].append(args.text())
        elif do == ("source", 1):
            self._delete(client, obj)
        elif do[0][:5] == "offer" and request == 0:
            held, fd = do[0][5:], fds.pop(0)
            if self.held and held == str(id(self.held)):
                kind = args.text()
                assert kind in self.held[0]
                self.held[1](kind, fd)
            else:
                os.close(fd)        # nobody is asked any more
        elif do[0][:5] == "offer" and request == 1:
            del client.objects[obj]
        else:
            raise AssertionError(do)

    def _replace(self, held):
        with self.lock:
            before, self.held = self.held, held
            if before and before[2]:
                client, source = before[2]
                for _ in range(2 if held and held[2] and held[2][0] is client else 1):  # as KWin
                    client.send(source, 1)
            for client in self.clients:
                if "device" in client.objects.values():
                    self._show(client)

    def _show(self, client):
        if self.held is None:
            client.send(self._device(client), 1, 0)
        else:
            self._offer(client, self.held[0], 1)

    def _offer(self, client, types, event):
        offer = FIRST_OFFER + client.offers
        client.offers += 1
        client.objects[offer] = f"offer{id(self.held) if event == 1 else ''}"
        client.send(self._device(client), 0, offer)
        for kind in types:
            client.send(offer, 0, kind)
        client.send(self._device(client), event, offer)

    @staticmethod
    def _device(client):
        return next(i for i, kind in client.objects.items() if kind == "device")
