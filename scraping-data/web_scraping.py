import requests
from bs4 import BeautifulSoup
import pandas as pd
from datetime import date, datetime
import regex
import json

headers = {
    "Accept-Encoding":"gzip, deflate, br, zstd", 
    "User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"
}

def getCompanies():
    response = requests.get('https://en.wikipedia.org/wiki/List_of_S%26P_500_companies', headers=headers)
    soup = BeautifulSoup(response.text, 'html.parser')
    table = soup.find('tbody')
    columns = ['symbol', 'security', 'gics_sector', 'gics_sub_industry', 'headquarters_location', 'date_added', 'cik', 'year_founded']
    company_list = []
    for rows in table.find_all('tr'):
        data = [row.get_text(strip=True) for row in rows.find_all("td")]
        if not data:
            pass
        else:
            company_list.append(data)
    dataframe = pd.DataFrame(company_list, columns=columns)
    return dataframe

def transformDate(dataframe):
    dataframe["date_added"] = pd.to_datetime(dataframe["date_added"], format="%Y-%m-%d")
    return dataframe

def generateDatabase(table_name, dataframe):
    columns = ", ".join(dataframe.columns)
    placeholder = ", ".join(['%s']*len(dataframe.columns))
    sql = f'INSERT INTO {table_name} ({columns}) VALUES ({placeholder})'
    values = [tuple(row) for row in dataframe.to_numpy()]
    return sql, values