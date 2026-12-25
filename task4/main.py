import tkinter as tk

from ui import SnakeApp


def main():
    root = tk.Tk()
    app = SnakeApp(root)
    root.protocol("WM_DELETE_WINDOW", app.on_close)
    root.mainloop()


if __name__ == "__main__":
    main()
