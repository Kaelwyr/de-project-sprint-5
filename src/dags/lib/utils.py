import os

def read_sql_query(file_path: str) -> str:
    """
    Читает SQL-запрос из файла.
    
    :param file_path: Путь к SQL-файлу
    :return: Строка с SQL-запросом
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"SQL-файл не найден по пути: {file_path}")
        
    with open(file_path, 'r', encoding='utf-8') as f:
        return f.read()
