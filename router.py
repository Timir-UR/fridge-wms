

class ShardRouter:
    def __init__(self, pools):
        self.pools = pools

    def get_pool(self, storage_id):
        if storage_id not in self.pools:
            raise ValueError(f"Неизвестное место хранения:{storage_id}")
        return self.pools[storage_id]