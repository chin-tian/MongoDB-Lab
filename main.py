# 实验入口

def main():
    print("MongoDB-Lab | Order query performance")
    print("Offline CLI help:")
    for name in ("generate_orders", "standalone_lab", "performance_lab", "verify_performance"):
        print(f"  python scripts/{name}.py --help")
    print("See README.md for input requirements and isolation checks.")


if __name__ == "__main__":
    main()
